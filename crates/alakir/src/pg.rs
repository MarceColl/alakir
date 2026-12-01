//! Managed Postgres host runtime adapter (`PgRuntime`) with both:
//! - `LocalPgRuntime`: drives real PostgreSQL (`initdb`, `pg_ctl`, `pg_basebackup`, `pg_rewind`, `psql`)
//!   using `synchronous_standby_names = 'ANY 1 (...)'` and fenced WAL archiving.
//! - `MockPgRuntime`: deterministic in-memory runtime for fast multi-node daemon E2E tests.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use alakir_core::pg::{format_sync_standby_names, parse_pg_lsn};
use alakir_core::types::{Database, DbName};
use tokio::process::Command as TokioCommand;

use crate::runtime::{BoxFuture, resolve_bin};

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PgRuntimeStatus {
    pub initialized: bool,
    pub running: bool,
    pub in_recovery: bool,
    pub wal_lsn: u64,
    pub timeline: u64,
    /// Last primary fencing token persisted OUTSIDE PGDATA (survives crash/reboot, never copied by basebackup!).
    pub persisted_fence_token: u64,
    /// Highest primary fencing token whose WAL epoch marker (`_alakir_fence`) is actually replayed
    /// inside this node's PostgreSQL database (Raft-equivalent `last_log_term`).
    pub wal_fence_token: u64,
    /// True when a running standby currently has an active, recently-heartbeating `walreceiver`.
    pub wal_streaming: bool,
    /// `application_name` of the currently streaming `walreceiver` (e.g. `alakir_n3_t9`), if any.
    /// Used to detect zombie `walreceiver` processes stuck on an obsolete epoch after `SIGHUP`!
    pub wal_receiver_app: Option<String>,
}

#[derive(Debug, Clone)]
pub struct PgPrimaryArgs {
    pub bind_host: String,
    pub app_password: String,
    pub repl_password: String,
    pub fence_token: u64,
    pub sync_standbys: Vec<String>,
    pub archive_command: Option<String>,
}

#[derive(Debug, Clone)]
pub struct PgStandbyArgs {
    pub bind_host: String,
    pub primary_host: String,
    pub primary_port: u16,
    pub app_password: String,
    pub repl_password: String,
    pub app_name: String,
    pub target_fence_token: u64,
    pub primary_timeline: u64,
    pub rewind: bool,
    /// When true (e.g. standby streaming stalled on a missing intermediate `.history` file or
    /// recycled WAL segment), skip `pg_rewind` and rebuild cleanly via atomic `pg_basebackup`.
    pub force_basebackup: bool,
}

/// Host adapter managing local PostgreSQL instances for Alakir's Managed Postgres controller.
pub trait PgRuntime: Send + Sync {
    fn inspect<'a>(&'a self, db: &'a Database) -> BoxFuture<'a, io::Result<PgRuntimeStatus>>;

    fn start_or_promote_primary<'a>(
        &'a self,
        db: &'a Database,
        args: &'a PgPrimaryArgs,
    ) -> BoxFuture<'a, io::Result<()>>;

    fn reload_primary<'a>(
        &'a self,
        db: &'a Database,
        args: &'a PgPrimaryArgs,
    ) -> BoxFuture<'a, io::Result<()>>;

    fn demote_immediate<'a>(&'a self, db: &'a Database) -> BoxFuture<'a, io::Result<()>>;

    fn start_standby<'a>(
        &'a self,
        db: &'a Database,
        args: &'a PgStandbyArgs,
    ) -> BoxFuture<'a, io::Result<()>>;

    /// Start an already-initialized stopped PG instance in read-only standby recovery so it
    /// replays local `pg_wal/` and reports its exact durable WAL LSN without accepting writes.
    fn start_local_recovery<'a>(
        &'a self,
        db: &'a Database,
        bind_host: &'a str,
    ) -> BoxFuture<'a, io::Result<()>>;

    fn stop_and_clean<'a>(&'a self, name: &'a DbName) -> BoxFuture<'a, io::Result<()>>;
}

/// In-memory Postgres runtime for macOS/CI multi-node daemon E2E tests.
#[derive(Default)]
pub struct MockPgRuntime {
    instances: Mutex<BTreeMap<DbName, MockPgInstance>>,
}

#[derive(Debug, Clone, Default)]
pub struct MockPgInstance {
    pub status: PgRuntimeStatus,
    pub sync_standbys: Vec<String>,
    pub fence_token: u64,
    pub following_primary: Option<String>,
    pub rewinds: u32,
}

impl MockPgRuntime {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn snapshot(&self) -> BTreeMap<DbName, MockPgInstance> {
        self.instances.lock().unwrap().clone()
    }

    /// Simulate WAL progress on a running primary or standby (for E2E failover tests).
    pub fn set_lsn(&self, name: &DbName, lsn: u64) {
        if let Some(inst) = self.instances.lock().unwrap().get_mut(name) {
            inst.status.wal_lsn = lsn;
        }
    }
}

impl PgRuntime for MockPgRuntime {
    fn inspect<'a>(&'a self, db: &'a Database) -> BoxFuture<'a, io::Result<PgRuntimeStatus>> {
        Box::pin(async move {
            let guard = self.instances.lock().unwrap();
            Ok(guard
                .get(&db.spec.name)
                .map(|i| i.status.clone())
                .unwrap_or_default())
        })
    }

    fn start_or_promote_primary<'a>(
        &'a self,
        db: &'a Database,
        args: &'a PgPrimaryArgs,
    ) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async move {
            let mut guard = self.instances.lock().unwrap();
            let inst = guard.entry(db.spec.name.clone()).or_default();
            inst.status.initialized = true;
            inst.status.running = true;
            inst.status.in_recovery = false;
            inst.status.timeline = inst.status.timeline.saturating_add(1).max(1);
            inst.status.wal_lsn = inst.status.wal_lsn.max(100);
            inst.status.wal_fence_token = inst.status.wal_fence_token.max(args.fence_token);
            inst.status.wal_streaming = false;
            inst.status.wal_receiver_app = None;
            inst.sync_standbys = args.sync_standbys.clone();
            inst.fence_token = args.fence_token;
            inst.following_primary = None;
            Ok(())
        })
    }

    fn reload_primary<'a>(
        &'a self,
        db: &'a Database,
        args: &'a PgPrimaryArgs,
    ) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async move {
            let mut guard = self.instances.lock().unwrap();
            if let Some(inst) = guard.get_mut(&db.spec.name) {
                inst.sync_standbys = args.sync_standbys.clone();
                inst.fence_token = args.fence_token;
            }
            Ok(())
        })
    }

    fn demote_immediate<'a>(&'a self, db: &'a Database) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async move {
            let mut guard = self.instances.lock().unwrap();
            if let Some(inst) = guard.get_mut(&db.spec.name) {
                inst.status.running = false;
                inst.status.in_recovery = true;
                inst.status.wal_streaming = false;
                inst.status.wal_receiver_app = None;
            }
            Ok(())
        })
    }

    fn start_standby<'a>(
        &'a self,
        db: &'a Database,
        args: &'a PgStandbyArgs,
    ) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async move {
            let mut guard = self.instances.lock().unwrap();
            let inst = guard.entry(db.spec.name.clone()).or_default();
            if args.rewind {
                inst.rewinds = inst.rewinds.saturating_add(1);
            }
            inst.status.initialized = true;
            inst.status.running = true;
            inst.status.in_recovery = true;
            inst.status.wal_streaming = true;
            inst.status.wal_receiver_app = Some(args.app_name.clone());
            inst.status.wal_fence_token = inst.status.wal_fence_token.max(args.target_fence_token);
            inst.status.timeline = inst.status.timeline.max(args.primary_timeline.max(1));
            inst.status.wal_lsn = inst.status.wal_lsn.max(100);
            inst.following_primary = Some(format!("{}:{}", args.primary_host, args.primary_port));
            Ok(())
        })
    }

    fn start_local_recovery<'a>(
        &'a self,
        db: &'a Database,
        _bind_host: &'a str,
    ) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async move {
            let mut guard = self.instances.lock().unwrap();
            if let Some(inst) = guard.get_mut(&db.spec.name) {
                inst.status.running = true;
                inst.status.in_recovery = true;
            }
            Ok(())
        })
    }

    fn stop_and_clean<'a>(&'a self, name: &'a DbName) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async move {
            self.instances.lock().unwrap().remove(name);
            Ok(())
        })
    }
}

/// Real PostgreSQL runtime backed by local `initdb`/`pg_ctl`/`pg_basebackup`/`pg_rewind`/`psql`.
///
/// Automatically drops privileges to the `postgres` system user when Alakir runs as `root`
/// (e.g. under `systemd` on NixOS) because PostgreSQL refuses to run as UID 0.
pub struct LocalPgRuntime {
    root_dir: PathBuf,
}

impl LocalPgRuntime {
    pub fn new(data_dir: impl AsRef<Path>) -> Self {
        Self {
            root_dir: data_dir.as_ref().join("pg"),
        }
    }

    fn db_dir(&self, name: &DbName) -> PathBuf {
        self.root_dir.join(&name.0)
    }

    /// Unix socket directory kept OUTSIDE PGDATA so `pg_basebackup` never copies
    /// `.s.PGSQL.<port>.lock` from the primary onto a standby!
    fn sock_dir(&self, name: &DbName) -> PathBuf {
        self.root_dir.join(format!(".{}.sock", name.0))
    }

    fn pg_bin(&self, db: &Database, tool: &str) -> PathBuf {
        if let Some(dir) = &db.spec.pg_bin_dir {
            let candidate = Path::new(dir).join(tool);
            if candidate.is_file() {
                return candidate;
            }
        }
        resolve_bin(tool)
    }

    fn is_root() -> bool {
        #[cfg(unix)]
        {
            std::fs::read_to_string("/proc/self/status")
                .ok()
                .and_then(|s| {
                    s.lines()
                        .find(|l| l.starts_with("Uid:"))
                        .and_then(|l| l.split_whitespace().nth(1))
                        .and_then(|u| u.parse::<u32>().ok())
                })
                .is_some_and(|uid| uid == 0)
        }
        #[cfg(not(unix))]
        {
            false
        }
    }

    fn pg_unix_user() -> (&'static str, u32, u32) {
        if let Ok(passwd) = std::fs::read_to_string("/etc/passwd") {
            for target in ["postgres", "nobody"] {
                if let Some(line) = passwd
                    .lines()
                    .find(|l| l.starts_with(&format!("{target}:")))
                {
                    let parts: Vec<&str> = line.split(':').collect();
                    if let (Some(u), Some(g)) = (
                        parts.get(2).and_then(|s| s.parse::<u32>().ok()),
                        parts.get(3).and_then(|s| s.parse::<u32>().ok()),
                    ) {
                        return (target, u, g);
                    }
                }
            }
        }
        ("nobody", 65534, 65534)
    }

    async fn run_pg_cmd(
        &self,
        bin: &Path,
        args: &[String],
        env: &[(&str, &str)],
    ) -> io::Result<std::process::Output> {
        let mut cmd = if Self::is_root() {
            let (user, uid, gid) = Self::pg_unix_user();
            let setpriv = resolve_bin("setpriv");
            let runuser = resolve_bin("runuser");
            if setpriv.is_file() {
                // `setpriv` drops privileges directly without opening PAM sessions (no journald spam).
                let mut c = TokioCommand::new(setpriv);
                c.arg(format!("--reuid={uid}"))
                    .arg(format!("--regid={gid}"))
                    .arg("--clear-groups")
                    .arg("--")
                    .arg(bin)
                    .args(args);
                c
            } else if runuser.is_file() {
                let mut c = TokioCommand::new(runuser);
                c.arg("-u").arg(user).arg("--").arg(bin).args(args);
                c
            } else {
                let mut c = TokioCommand::new(resolve_bin("su"));
                let mut joined = shell_quote(&bin.to_string_lossy());
                for a in args {
                    joined.push(' ');
                    joined.push_str(&shell_quote(a));
                }
                c.arg("-s").arg("/bin/sh").arg(user).arg("-c").arg(joined);
                c
            }
        } else {
            let mut c = TokioCommand::new(bin);
            c.args(args);
            c
        };
        for (k, v) in env {
            cmd.env(k, v);
        }
        cmd.output().await
    }

    async fn ensure_dir_owner(&self, path: &Path) -> io::Result<()> {
        fs::create_dir_all(path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o700));
            if Self::is_root() {
                let (user, _, _) = Self::pg_unix_user();
                let _ = TokioCommand::new(resolve_bin("chown"))
                    .arg("-R")
                    .arg(user)
                    .arg(path)
                    .output()
                    .await;
            }
        }
        Ok(())
    }

    async fn write_conf_files(
        &self,
        name: &DbName,
        dir: &Path,
        bind_host: &str,
        port: u16,
        sync_standbys: &[String],
        archive_command: Option<&str>,
    ) -> io::Result<()> {
        let sock_dir = self.sock_dir(name);
        self.ensure_dir_owner(&sock_dir).await?;
        let listen = if bind_host == "*" || bind_host == "0.0.0.0" {
            "*".to_string()
        } else if bind_host == "127.0.0.1" {
            "127.0.0.1".to_string()
        } else {
            format!("127.0.0.1,{bind_host}")
        };
        let sync_line = format_sync_standby_names(sync_standbys);
        let archive_mode = if archive_command.is_some() {
            "on"
        } else {
            "off"
        };
        let archive_cmd = archive_command.unwrap_or("");
        let conf = format!(
            "# Managed by Alakir\n\
             listen_addresses = '{listen}'\n\
             port = {port}\n\
             shared_buffers = '16MB'\n\
             max_connections = 50\n\
             wal_level = 'replica'\n\
             wal_keep_size = '16MB'\n\
             max_wal_senders = 10\n\
             max_replication_slots = 10\n\
             wal_log_hints = on\n\
             wal_sender_timeout = '2s'\n\
             wal_receiver_timeout = '2s'\n\
             wal_receiver_status_interval = '200ms'\n\
             hot_standby = on\n\
             synchronous_commit = remote_apply\n\
             synchronous_standby_names = '{sync_line}'\n\
             archive_mode = {archive_mode}\n\
             archive_command = '{archive_cmd}'\n\
             unix_socket_directories = '{sock}'\n",
            sock = sock_dir.display()
        );
        let alakir_conf = dir.join("alakir.conf");
        fs::write(&alakir_conf, conf)?;

        let pg_conf = dir.join("postgresql.conf");
        let existing = fs::read_to_string(&pg_conf).unwrap_or_default();
        if !existing.contains("include_if_exists = 'alakir.conf'") {
            let updated = format!("{existing}\ninclude_if_exists = 'alakir.conf'\n");
            fs::write(&pg_conf, updated)?;
        }

        let hba = "\
# Managed by Alakir
local   all             all                                     trust
host    all             all             127.0.0.1/32            scram-sha-256
host    all             all             ::1/128                 scram-sha-256
host    all             all             0.0.0.0/0               scram-sha-256
host    replication     alakir_repl     0.0.0.0/0               scram-sha-256
";
        fs::write(dir.join("pg_hba.conf"), hba)?;
        self.ensure_dir_owner(dir).await?;
        Ok(())
    }

    async fn run_psql_env(
        &self,
        db: &Database,
        _dir: &Path,
        sql: &str,
        env: &[(&str, &str)],
    ) -> io::Result<String> {
        let sock = self.sock_dir(&db.spec.name);
        let out = self
            .run_pg_cmd(
                &self.pg_bin(db, "psql"),
                &[
                    "-h".into(),
                    sock.to_string_lossy().into_owned(),
                    "-p".into(),
                    db.spec.pg_port.to_string(),
                    "-U".into(),
                    "postgres".into(),
                    "-d".into(),
                    "postgres".into(),
                    "-t".into(),
                    "-A".into(),
                    "-c".into(),
                    sql.into(),
                ],
                env,
            )
            .await?;
        if !out.status.success() {
            return Err(io::Error::other(format!(
                "psql failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
    }

    async fn run_psql(&self, db: &Database, dir: &Path, sql: &str) -> io::Result<String> {
        self.run_psql_env(db, dir, sql, &[]).await
    }

    async fn bootstrap_roles_and_db(
        &self,
        db: &Database,
        dir: &Path,
        app_pw: &str,
        repl_pw: &str,
    ) -> io::Result<()> {
        let name = &db.spec.name.0;
        let esc_app = app_pw.replace('\'', "''");
        let esc_repl = repl_pw.replace('\'', "''");
        let async_env = [("PGOPTIONS", "-c synchronous_commit=off")];
        let role_sql = format!(
            "DO $$ BEGIN \
               IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{name}') THEN \
                 CREATE ROLE \"{name}\" WITH LOGIN PASSWORD '{esc_app}'; \
               ELSE \
                 ALTER ROLE \"{name}\" WITH LOGIN PASSWORD '{esc_app}'; \
               END IF; \
               IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'alakir_repl') THEN \
                 CREATE ROLE alakir_repl WITH REPLICATION LOGIN PASSWORD '{esc_repl}'; \
               ELSE \
                 ALTER ROLE alakir_repl WITH REPLICATION LOGIN PASSWORD '{esc_repl}'; \
               END IF; \
             END $$;"
        );
        self.run_psql_env(db, dir, &role_sql, &async_env).await?;

        let exists = self
            .run_psql_env(
                db,
                dir,
                &format!("SELECT 1 FROM pg_database WHERE datname = '{name}';"),
                &async_env,
            )
            .await?;
        if exists.trim() != "1" {
            self.run_psql_env(
                db,
                dir,
                &format!("CREATE DATABASE \"{name}\" OWNER \"{name}\";"),
                &async_env,
            )
            .await?;
        }
        let _ = fs::write(dir.join(".alakir_bootstrapped"), b"1");
        Ok(())
    }

    /// Fence token file stored OUTSIDE PGDATA (`<root>/.<db>.fence_token`) so `pg_basebackup`
    /// never copies a primary's fencing token onto standbys!
    fn fence_token_path(&self, name: &DbName) -> PathBuf {
        self.root_dir.join(format!(".{}.fence_token", name.0))
    }

    fn read_persisted_fence_token(&self, name: &DbName) -> u64 {
        fs::read_to_string(self.fence_token_path(name))
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(0)
    }

    fn write_persisted_fence_token(&self, name: &DbName, token: u64) {
        let _ = fs::create_dir_all(&self.root_dir);
        let _ = fs::write(self.fence_token_path(name), token.to_string());
    }

    /// Remove a stale `postmaster.pid` (and stale Unix socket lockfiles in `sock_dir`) left
    /// behind after an abrupt container stop/restart where the recorded PID either no longer
    /// exists or was recycled to a non-postgres process.
    fn pid_is_live_postgres(pid: u32) -> bool {
        #[cfg(target_os = "linux")]
        {
            let proc_cmd = format!("/proc/{pid}/cmdline");
            match fs::read(&proc_cmd) {
                Ok(bytes) => String::from_utf8_lossy(&bytes).contains("postgres"),
                Err(_) => false,
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = pid;
            true
        }
    }

    fn clean_stale_postmaster_pid(&self, name: &DbName, dir: &Path) {
        let pid_path = dir.join("postmaster.pid");
        if let Ok(raw) = fs::read_to_string(&pid_path) {
            let live = raw
                .lines()
                .next()
                .and_then(|l| l.trim().parse::<u32>().ok())
                .is_some_and(Self::pid_is_live_postgres);
            if !live {
                let _ = fs::remove_file(&pid_path);
            }
        }
        let sock_dir = self.sock_dir(name);
        if let Ok(entries) = fs::read_dir(&sock_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                let fname = entry.file_name();
                let fname = fname.to_string_lossy();
                if fname.starts_with(".s.PGSQL.") && fname.ends_with(".lock") {
                    let live = fs::read_to_string(&path)
                        .ok()
                        .and_then(|raw| {
                            raw.lines()
                                .next()
                                .and_then(|l| l.trim().parse::<u32>().ok())
                        })
                        .is_some_and(Self::pid_is_live_postgres);
                    if !live {
                        let _ = fs::remove_file(&path);
                        let sock_file = sock_dir.join(fname.trim_end_matches(".lock"));
                        let _ = fs::remove_file(&sock_file);
                    }
                }
            }
        }
    }

    async fn run_atomic_basebackup(
        &self,
        db: &Database,
        dir: &Path,
        args: &PgStandbyArgs,
    ) -> io::Result<()> {
        self.ensure_dir_owner(&self.root_dir).await?;
        let tmp_dir = self
            .root_dir
            .join(format!(".{}.basebackup.tmp", db.spec.name.0));
        let _ = fs::remove_dir_all(&tmp_dir);
        self.ensure_dir_owner(&tmp_dir).await?;
        let out = tokio::time::timeout(
            Duration::from_secs(15),
            self.run_pg_cmd(
                &self.pg_bin(db, "pg_basebackup"),
                &[
                    "-h".into(),
                    args.primary_host.clone(),
                    "-p".into(),
                    args.primary_port.to_string(),
                    "-U".into(),
                    "alakir_repl".into(),
                    "-D".into(),
                    tmp_dir.to_string_lossy().into_owned(),
                    "-Fp".into(),
                    "-Xs".into(),
                    "-c".into(),
                    "fast".into(),
                    "-R".into(),
                ],
                &[
                    ("PGPASSWORD", &args.repl_password),
                    ("PGCONNECT_TIMEOUT", "3"),
                ],
            ),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "pg_basebackup timed out"))??;
        if !out.status.success() {
            let _ = fs::remove_dir_all(&tmp_dir);
            return Err(io::Error::other(format!(
                "pg_basebackup failed: {}",
                String::from_utf8_lossy(&out.stderr)
            )));
        }
        let _ = fs::remove_dir_all(dir);
        fs::rename(&tmp_dir, dir)?;
        Ok(())
    }
}

impl PgRuntime for LocalPgRuntime {
    fn inspect<'a>(&'a self, db: &'a Database) -> BoxFuture<'a, io::Result<PgRuntimeStatus>> {
        Box::pin(async move {
            let dir = self.db_dir(&db.spec.name);
            let initialized = dir.join("PG_VERSION").is_file();
            if !initialized {
                return Ok(PgRuntimeStatus::default());
            }
            self.clean_stale_postmaster_pid(&db.spec.name, &dir);
            let persisted_fence_token = self.read_persisted_fence_token(&db.spec.name);
            let status_out = self
                .run_pg_cmd(
                    &self.pg_bin(db, "pg_ctl"),
                    &[
                        "-D".into(),
                        dir.to_string_lossy().into_owned(),
                        "status".into(),
                    ],
                    &[],
                )
                .await?;
            if !status_out.status.success() {
                return Ok(PgRuntimeStatus {
                    initialized: true,
                    running: false,
                    persisted_fence_token,
                    ..Default::default()
                });
            }
            let query = "SELECT pg_is_in_recovery(), \
                CASE WHEN pg_is_in_recovery() THEN GREATEST(\
                    COALESCE(pg_last_wal_receive_lsn(), '0/0'::pg_lsn), \
                    COALESCE(pg_last_wal_replay_lsn(), '0/0'::pg_lsn), \
                    COALESCE((SELECT checkpoint_lsn FROM pg_control_checkpoint()), '0/0'::pg_lsn)\
                )::text ELSE pg_current_wal_lsn()::text END, \
                GREATEST(\
                    (SELECT timeline_id FROM pg_control_checkpoint()), \
                    COALESCE((SELECT received_tli FROM pg_stat_wal_receiver LIMIT 1), 0), \
                    COALESCE((SELECT max(('x' || left(name, 8))::bit(32)::int) FROM pg_ls_dir('pg_wal') AS name WHERE name ~ '^[0-9A-Fa-f]{8}(\\.history|[0-9A-Fa-f]{16})$'), 0)\
                ), \
                EXISTS(\
                    SELECT 1 FROM pg_stat_wal_receiver \
                    WHERE status = 'streaming' \
                      AND COALESCE(last_msg_receipt_time, '-infinity'::timestamptz) > now() - interval '3 seconds'\
                ), \
                CASE WHEN to_regclass('public._alakir_fence') IS NOT NULL \
                    THEN COALESCE((xpath('/row/fence_token/text()', query_to_xml('SELECT fence_token FROM public._alakir_fence WHERE id = 1', false, true, '')))[1]::text::bigint, 0) \
                    ELSE 0 END, \
                COALESCE((\
                    SELECT substring(conninfo FROM 'application_name=([^[:space:]]+)') \
                    FROM pg_stat_wal_receiver \
                    WHERE status = 'streaming' \
                    LIMIT 1\
                ), '');";
            match self.run_psql(db, &dir, query).await {
                Ok(line) => {
                    let parts: Vec<&str> = line.trim().split('|').collect();
                    let in_recovery = parts.first().is_some_and(|v| *v == "t");
                    let wal_lsn = parts.get(1).and_then(|s| parse_pg_lsn(s)).unwrap_or(0);
                    let timeline = parts
                        .get(2)
                        .and_then(|s| s.parse::<u64>().ok())
                        .unwrap_or(1);
                    let wal_streaming = parts.get(3).is_some_and(|v| *v == "t");
                    let wal_fence_token = parts
                        .get(4)
                        .and_then(|s| s.parse::<u64>().ok())
                        .unwrap_or(0);
                    let wal_receiver_app = parts
                        .get(5)
                        .map(|s| s.trim())
                        .filter(|s| !s.is_empty())
                        .map(str::to_string);
                    Ok(PgRuntimeStatus {
                        initialized: true,
                        running: true,
                        in_recovery,
                        wal_lsn,
                        timeline,
                        persisted_fence_token,
                        wal_fence_token,
                        wal_streaming,
                        wal_receiver_app,
                    })
                }
                Err(_) => Ok(PgRuntimeStatus {
                    initialized: true,
                    running: true,
                    in_recovery: dir.join("standby.signal").is_file(),
                    wal_lsn: 0,
                    timeline: 0,
                    persisted_fence_token,
                    wal_fence_token: 0,
                    wal_streaming: false,
                    wal_receiver_app: None,
                }),
            }
        })
    }

    fn start_or_promote_primary<'a>(
        &'a self,
        db: &'a Database,
        args: &'a PgPrimaryArgs,
    ) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async move {
            let dir = self.db_dir(&db.spec.name);
            let cur = self.inspect(db).await?;
            if !cur.initialized {
                self.ensure_dir_owner(&self.root_dir).await?;
                self.ensure_dir_owner(&dir).await?;
                let pw_file = self.root_dir.join(format!(".pw-{}", db.spec.name.0));
                fs::write(&pw_file, &args.app_password)?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let _ = fs::set_permissions(&pw_file, fs::Permissions::from_mode(0o600));
                    if Self::is_root() {
                        let (user, _, _) = Self::pg_unix_user();
                        let _ = TokioCommand::new(resolve_bin("chown"))
                            .arg(user)
                            .arg(&pw_file)
                            .output()
                            .await;
                    }
                }
                let out = self
                    .run_pg_cmd(
                        &self.pg_bin(db, "initdb"),
                        &[
                            "-D".into(),
                            dir.to_string_lossy().into_owned(),
                            "-U".into(),
                            "postgres".into(),
                            "--auth=scram-sha-256".into(),
                            "--auth-local=trust".into(),
                            "--no-sync".into(),
                            format!("--pwfile={}", pw_file.display()),
                        ],
                        &[],
                    )
                    .await?;
                let _ = fs::remove_file(&pw_file);
                if !out.status.success() {
                    return Err(io::Error::other(format!(
                        "initdb failed: {}",
                        String::from_utf8_lossy(&out.stderr)
                    )));
                }
            }

            self.write_conf_files(
                &db.spec.name,
                &dir,
                &args.bind_host,
                db.spec.pg_port,
                &args.sync_standbys,
                args.archive_command.as_deref(),
            )
            .await?;

            if cur.running && cur.in_recovery {
                // Reload `synchronous_standby_names = 'ANY 1 (...)'` BEFORE promoting so the
                // promoted primary enforces RPO=0 sync replication from the very first write!
                let _ = self
                    .run_pg_cmd(
                        &self.pg_bin(db, "pg_ctl"),
                        &[
                            "-D".into(),
                            dir.to_string_lossy().into_owned(),
                            "reload".into(),
                        ],
                        &[],
                    )
                    .await;
                let out = tokio::time::timeout(
                    Duration::from_secs(7),
                    self.run_pg_cmd(
                        &self.pg_bin(db, "pg_ctl"),
                        &[
                            "-D".into(),
                            dir.to_string_lossy().into_owned(),
                            "-t".into(),
                            "5".into(),
                            "-w".into(),
                            "promote".into(),
                        ],
                        &[],
                    ),
                )
                .await
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::TimedOut, "pg_ctl promote timed out")
                })??;
                if !out.status.success() {
                    return Err(io::Error::other(format!(
                        "pg_ctl promote failed: {}",
                        String::from_utf8_lossy(&out.stderr)
                    )));
                }
                let _ = self
                    .run_pg_cmd(
                        &self.pg_bin(db, "pg_ctl"),
                        &[
                            "-D".into(),
                            dir.to_string_lossy().into_owned(),
                            "reload".into(),
                        ],
                        &[],
                    )
                    .await;
            } else if !cur.running {
                let log_file = dir.join("postgres.log");
                if cur.initialized {
                    // CRITICAL RPO=0 FIX: Never remove `standby.signal` and boot into crash
                    // recovery on an already-initialized stopped node! Crash recovery ignores
                    // `.history` timeline switches (`00000002.history`, etc.) and boots backwards
                    // onto an older timeline, dropping newer-timeline commits! Always clear
                    // `primary_conninfo`, start in standby recovery (`recovery_target_timeline =
                    // 'latest'`) to replay 100% of local `pg_wal/` timelines, and THEN promote!
                    let _ = fs::write(dir.join("postgresql.auto.conf"), b"");
                    fs::write(dir.join("standby.signal"), b"")?;
                    self.ensure_dir_owner(&dir).await?;
                } else {
                    let _ = fs::remove_file(dir.join("standby.signal"));
                }
                let out = tokio::time::timeout(
                    Duration::from_secs(7),
                    self.run_pg_cmd(
                        &self.pg_bin(db, "pg_ctl"),
                        &[
                            "-D".into(),
                            dir.to_string_lossy().into_owned(),
                            "-l".into(),
                            log_file.to_string_lossy().into_owned(),
                            "-t".into(),
                            "5".into(),
                            "-w".into(),
                            "start".into(),
                        ],
                        &[],
                    ),
                )
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "pg_ctl start timed out"))??;
                if !out.status.success() {
                    return Err(io::Error::other(format!(
                        "pg_ctl start failed: {}",
                        String::from_utf8_lossy(&out.stderr)
                    )));
                }
                if cur.initialized {
                    let prom = tokio::time::timeout(
                        Duration::from_secs(7),
                        self.run_pg_cmd(
                            &self.pg_bin(db, "pg_ctl"),
                            &[
                                "-D".into(),
                                dir.to_string_lossy().into_owned(),
                                "-t".into(),
                                "5".into(),
                                "-w".into(),
                                "promote".into(),
                            ],
                            &[],
                        ),
                    )
                    .await
                    .map_err(|_| {
                        io::Error::new(io::ErrorKind::TimedOut, "pg_ctl promote timed out")
                    })??;
                    if !prom.status.success() {
                        return Err(io::Error::other(format!(
                            "pg_ctl promote failed after recovery start: {}",
                            String::from_utf8_lossy(&prom.stderr)
                        )));
                    }
                }
            }

            self.write_persisted_fence_token(&db.spec.name, args.fence_token);
            // CRITICAL RPO=0 WAL EPOCH MARKER (Raft leader no-op equivalent!):
            // Write `args.fence_token` directly into PostgreSQL's WAL BEFORE any client write can
            // commit in this epoch. Under `synchronous_commit = remote_apply`, no standby can ack
            // any client commit in epoch `T` without first replaying `_alakir_fence = T`, and no
            // lagging standby or stale former primary can ever report `wal_fence_token >= T`!
            let marker_sql = format!(
                "CREATE TABLE IF NOT EXISTS _alakir_fence (id INT PRIMARY KEY, fence_token BIGINT NOT NULL); \
                 INSERT INTO _alakir_fence (id, fence_token) VALUES (1, {}) \
                 ON CONFLICT (id) DO UPDATE SET fence_token = GREATEST(_alakir_fence.fence_token, EXCLUDED.fence_token);",
                args.fence_token
            );
            self.run_psql_env(
                db,
                &dir,
                &marker_sql,
                &[("PGOPTIONS", "-c synchronous_commit=off")],
            )
            .await?;
            // Bootstrap roles & app DB only on a freshly `initdb`'d cluster (promoted standbys
            // already have them replicated via WAL, and synchronous_commit=off avoids sync stalls).
            if !cur.initialized && !dir.join(".alakir_bootstrapped").is_file() {
                self.bootstrap_roles_and_db(db, &dir, &args.app_password, &args.repl_password)
                    .await?;
            }
            // Flush an immediate CHECKPOINT right after promotion so `pg_control` reflects the
            // new `timeline_id` within ~10ms (instead of waiting ~7s for a spread checkpoint),
            // enabling instant `pg_rewind` and accurate timeline reporting on all standbys!
            let _ = self
                .run_psql_env(
                    db,
                    &dir,
                    "CHECKPOINT;",
                    &[("PGOPTIONS", "-c synchronous_commit=off")],
                )
                .await;
            Ok(())
        })
    }

    fn reload_primary<'a>(
        &'a self,
        db: &'a Database,
        args: &'a PgPrimaryArgs,
    ) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async move {
            let dir = self.db_dir(&db.spec.name);
            self.write_conf_files(
                &db.spec.name,
                &dir,
                &args.bind_host,
                db.spec.pg_port,
                &args.sync_standbys,
                args.archive_command.as_deref(),
            )
            .await?;
            let _ = self
                .run_pg_cmd(
                    &self.pg_bin(db, "pg_ctl"),
                    &[
                        "-D".into(),
                        dir.to_string_lossy().into_owned(),
                        "reload".into(),
                    ],
                    &[],
                )
                .await?;
            Ok(())
        })
    }

    fn demote_immediate<'a>(&'a self, db: &'a Database) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async move {
            let dir = self.db_dir(&db.spec.name);
            if !dir.join("PG_VERSION").is_file() {
                return Ok(());
            }
            let stop = tokio::time::timeout(
                Duration::from_secs(4),
                self.run_pg_cmd(
                    &self.pg_bin(db, "pg_ctl"),
                    &[
                        "-D".into(),
                        dir.to_string_lossy().into_owned(),
                        "-m".into(),
                        "immediate".into(),
                        "-t".into(),
                        "3".into(),
                        "stop".into(),
                    ],
                    &[],
                ),
            )
            .await;
            if !matches!(stop, Ok(Ok(ref o)) if o.status.success()) {
                // Escalate to SIGKILL on postmaster + its process group if a child hung after
                // container pause/unpause (avoids Postgres's 60s default pg_ctl stop stall!).
                if let Ok(raw) = fs::read_to_string(dir.join("postmaster.pid"))
                    && let Some(pid) = raw
                        .lines()
                        .next()
                        .and_then(|l| l.trim().parse::<u32>().ok())
                    && Self::pid_is_live_postgres(pid)
                {
                    let _ = TokioCommand::new("/bin/sh")
                        .args(["-c", &format!("kill -9 -{pid} {pid} 2>/dev/null || true")])
                        .output()
                        .await;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                self.clean_stale_postmaster_pid(&db.spec.name, &dir);
            }
            Ok(())
        })
    }

    fn start_standby<'a>(
        &'a self,
        db: &'a Database,
        args: &'a PgStandbyArgs,
    ) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async move {
            let dir = self.db_dir(&db.spec.name);
            let cur = self.inspect(db).await?;

            // If Postgres is running but stuck in startup recovery (`wal_lsn == 0` -> psql rejected
            // with "the database system is starting up"), treat as needing full rewind/basebackup!
            let wedged_startup = cur.running && cur.wal_lsn == 0;
            let needs_rewind = cur.initialized
                && (args.rewind
                    || args.force_basebackup
                    || wedged_startup
                    || !dir.join("standby.signal").is_file());
            let mut need_basebackup = !cur.initialized || args.force_basebackup;
            if needs_rewind {
                if cur.running {
                    if args.force_basebackup || wedged_startup {
                        // We are about to replace PGDATA via atomic `pg_basebackup` (or recovery
                        // is wedged with a zombie walreceiver); stop immediately with SIGKILL
                        // fallback instead of stalling on `pg_ctl -m fast stop`!
                        self.demote_immediate(db).await?;
                    } else {
                        // Prefer a clean fast shutdown so `pg_control` is cleanly shut down for
                        // `pg_rewind` WITHOUT ever running `postgres --single` (which would promote
                        // a standby in recovery to `timeline + 1` without holding a Raft lease!).
                        let fast = tokio::time::timeout(
                            Duration::from_secs(4),
                            self.run_pg_cmd(
                                &self.pg_bin(db, "pg_ctl"),
                                &[
                                    "-D".into(),
                                    dir.to_string_lossy().into_owned(),
                                    "-m".into(),
                                    "fast".into(),
                                    "-t".into(),
                                    "3".into(),
                                    "stop".into(),
                                ],
                                &[],
                            ),
                        )
                        .await;
                        if !matches!(fast, Ok(Ok(ref o)) if o.status.success()) {
                            self.demote_immediate(db).await?;
                        }
                    }
                }
                self.clean_stale_postmaster_pid(&db.spec.name, &dir);
                // If target timeline >= source primary's timeline (same timeline collision OR
                // higher stale timeline from an unwound branch), `pg_rewind` either no-ops or
                // leaves stale higher-timeline history files that wedge startup recovery.
                // Go straight to atomic `pg_basebackup` in that case!
                let skip_rewind = args.force_basebackup
                    || (args.primary_timeline > 0 && cur.timeline >= args.primary_timeline);
                if skip_rewind {
                    need_basebackup = true;
                } else {
                    let src_conn = format!(
                        "host={} port={} user=postgres dbname=postgres password={} connect_timeout=3",
                        args.primary_host, args.primary_port, args.app_password
                    );
                    // PostgreSQL 13+ `pg_rewind` natively handles dirty `pg_control` safely without
                    // promoting standbys; fall back to atomic `pg_basebackup` on any failure.
                    let out = tokio::time::timeout(
                        Duration::from_secs(10),
                        self.run_pg_cmd(
                            &self.pg_bin(db, "pg_rewind"),
                            &[
                                format!("--target-pgdata={}", dir.display()),
                                format!("--source-server={src_conn}"),
                            ],
                            &[],
                        ),
                    )
                    .await;
                    let rewind_performed = match &out {
                        Ok(Ok(o)) if o.status.success() => {
                            let stdout = String::from_utf8_lossy(&o.stdout).to_ascii_lowercase();
                            let stderr = String::from_utf8_lossy(&o.stderr).to_ascii_lowercase();
                            let same_tl_noop = stdout.contains("same timeline")
                                || stderr.contains("same timeline");
                            !same_tl_noop
                        }
                        _ => false,
                    };
                    if !rewind_performed {
                        // Fall back to atomic pg_basebackup (WITHOUT deleting `dir` until backup succeeds!).
                        need_basebackup = true;
                    }
                }
            }

            let mut did_basebackup = false;
            if need_basebackup {
                self.run_atomic_basebackup(db, &dir, args).await?;
                did_basebackup = true;
            }

            let conninfo = format!(
                "primary_conninfo = 'host={} port={} user=alakir_repl password={} application_name={}'\n",
                args.primary_host, args.primary_port, args.repl_password, args.app_name
            );
            fs::write(dir.join("postgresql.auto.conf"), &conninfo)?;
            fs::write(dir.join("standby.signal"), b"")?;
            self.write_conf_files(
                &db.spec.name,
                &dir,
                &args.bind_host,
                db.spec.pg_port,
                &[],
                None,
            )
            .await?;

            let now_cur = self.inspect(db).await?;
            if !now_cur.running {
                let log_file = dir.join("postgres.log");
                let out = tokio::time::timeout(
                    Duration::from_secs(7),
                    self.run_pg_cmd(
                        &self.pg_bin(db, "pg_ctl"),
                        &[
                            "-D".into(),
                            dir.to_string_lossy().into_owned(),
                            "-l".into(),
                            log_file.to_string_lossy().into_owned(),
                            "-t".into(),
                            "5".into(),
                            "-w".into(),
                            "start".into(),
                        ],
                        &[],
                    ),
                )
                .await;
                let started_ok = matches!(out, Ok(Ok(ref o)) if o.status.success());
                if !started_ok {
                    // Kill any wedged postmaster left running after `pg_ctl -t 5 start` timed out!
                    let _ = self.demote_immediate(db).await;
                    if !did_basebackup {
                        // Standby failed to start (e.g. timeline history divergence where
                        // `pg_rewind` left corrupt tail); recover via atomic `pg_basebackup`!
                        self.run_atomic_basebackup(db, &dir, args).await?;
                        fs::write(dir.join("postgresql.auto.conf"), &conninfo)?;
                        fs::write(dir.join("standby.signal"), b"")?;
                        self.write_conf_files(
                            &db.spec.name,
                            &dir,
                            &args.bind_host,
                            db.spec.pg_port,
                            &[],
                            None,
                        )
                        .await?;
                        let retry = tokio::time::timeout(
                            Duration::from_secs(7),
                            self.run_pg_cmd(
                                &self.pg_bin(db, "pg_ctl"),
                                &[
                                    "-D".into(),
                                    dir.to_string_lossy().into_owned(),
                                    "-l".into(),
                                    log_file.to_string_lossy().into_owned(),
                                    "-t".into(),
                                    "5".into(),
                                    "-w".into(),
                                    "start".into(),
                                ],
                                &[],
                            ),
                        )
                        .await
                        .map_err(|_| {
                            io::Error::new(
                                io::ErrorKind::TimedOut,
                                "standby pg_ctl start timed out after basebackup",
                            )
                        })??;
                        if !retry.status.success() {
                            return Err(io::Error::other(format!(
                                "standby pg_ctl start failed after basebackup: {}",
                                String::from_utf8_lossy(&retry.stderr)
                            )));
                        }
                    } else {
                        return Err(io::Error::other("standby pg_ctl start failed"));
                    }
                }
            } else {
                let _ = self
                    .run_pg_cmd(
                        &self.pg_bin(db, "pg_ctl"),
                        &[
                            "-D".into(),
                            dir.to_string_lossy().into_owned(),
                            "reload".into(),
                        ],
                        &[],
                    )
                    .await;
            }
            Ok(())
        })
    }

    fn start_local_recovery<'a>(
        &'a self,
        db: &'a Database,
        bind_host: &'a str,
    ) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async move {
            let dir = self.db_dir(&db.spec.name);
            let cur = self.inspect(db).await?;
            if !cur.initialized || cur.running {
                return Ok(());
            }
            // CRITICAL: clear any stale `primary_conninfo` BEFORE local read-only recovery so
            // PostgreSQL replays ONLY local `pg_wal/` and never streams diverged WAL from an
            // old primary on the same timeline ID!
            let _ = fs::write(dir.join("postgresql.auto.conf"), b"");
            fs::write(dir.join("standby.signal"), b"")?;
            self.write_conf_files(&db.spec.name, &dir, bind_host, db.spec.pg_port, &[], None)
                .await?;
            let log_file = dir.join("postgres.log");
            let out = tokio::time::timeout(
                Duration::from_secs(7),
                self.run_pg_cmd(
                    &self.pg_bin(db, "pg_ctl"),
                    &[
                        "-D".into(),
                        dir.to_string_lossy().into_owned(),
                        "-l".into(),
                        log_file.to_string_lossy().into_owned(),
                        "-t".into(),
                        "5".into(),
                        "-w".into(),
                        "start".into(),
                    ],
                    &[],
                ),
            )
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "pg_ctl start timed out"))??;
            if !out.status.success() {
                return Err(io::Error::other(format!(
                    "local recovery pg_ctl start failed: {}",
                    String::from_utf8_lossy(&out.stderr)
                )));
            }
            Ok(())
        })
    }

    fn stop_and_clean<'a>(&'a self, name: &'a DbName) -> BoxFuture<'a, io::Result<()>> {
        Box::pin(async move {
            let dir = self.db_dir(name);
            if dir.join("PG_VERSION").is_file() {
                let _ = self
                    .run_pg_cmd(
                        &resolve_bin("pg_ctl"),
                        &[
                            "-D".into(),
                            dir.to_string_lossy().into_owned(),
                            "-m".into(),
                            "fast".into(),
                            "stop".into(),
                        ],
                        &[],
                    )
                    .await;
            }
            let _ = fs::remove_dir_all(&dir);
            let _ = fs::remove_dir_all(self.sock_dir(name));
            let _ = fs::remove_file(self.fence_token_path(name));
            Ok(())
        })
    }
}

fn shell_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}
