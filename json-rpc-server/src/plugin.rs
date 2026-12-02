//! Application plugins. A plugin registers methods on an existing [`RpcServer`].
//!
//! [`ServerPlugin::NAME`] is the plugin name. Method names are the strings the
//! plugin passes to [`RpcServer::register`], [`RpcServer::register_with_ack`],
//! and [`RpcServer::register_stream`]. The server does not start a
//! [`PluginHandle::with_maintenance`] task.

use std::{future::Future, pin::Pin, time::Duration};

use super::{RegistrationError, RpcServer};

type InstallFuture = Pin<Box<dyn Future<Output = Result<PluginHandle, PluginError>> + Send>>;
type MaintenanceFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Registers methods on a server during [`ServerPlugin::install`].
pub trait ServerPlugin: Send + 'static {
    /// Plugin name. This is not a JSON-RPC method name.
    const NAME: &'static str;

    /// Register this plugin's methods and return its handle.
    ///
    /// # Errors
    ///
    /// [`PluginError::Registration`] when a method is reserved or already present.
    fn install(
        self,
        server: &RpcServer,
    ) -> impl Future<Output = Result<PluginHandle, PluginError>> + Send;
}

/// Failure from [`ServerPlugin::install`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PluginError {
    /// [`RpcServer::register`], [`RpcServer::register_with_ack`], or
    /// [`RpcServer::register_stream`] refused the name.
    Registration(RegistrationError),
}

impl std::fmt::Display for PluginError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Registration(error) => write!(formatter, "{error}"),
        }
    }
}

impl std::error::Error for PluginError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Registration(error) => Some(error),
        }
    }
}

/// Type-erased [`ServerPlugin`].
pub struct BoxedPlugin {
    install: Box<dyn FnOnce(RpcServer) -> InstallFuture + Send>,
}

impl BoxedPlugin {
    /// Store `plugin` so [`Self::install`] can run it later.
    pub fn new<P>(plugin: P) -> Self
    where
        P: ServerPlugin,
    {
        Self {
            install: Box::new(move |server: RpcServer| -> InstallFuture {
                Box::pin(async move { plugin.install(&server).await })
            }),
        }
    }

    /// Run the stored [`ServerPlugin::install`] against `server`.
    ///
    /// # Errors
    ///
    /// The plugin's [`PluginError`].
    pub async fn install(self, server: &RpcServer) -> Result<PluginHandle, PluginError> {
        (self.install)(server.clone()).await
    }
}

/// Handle returned by a successful install.
///
/// The maintenance task stays stored here. This crate does not spawn it.
#[derive(Default)]
pub struct PluginHandle {
    maintenance: Option<Maintenance>,
}

impl PluginHandle {
    /// Handle with no maintenance task.
    pub fn new() -> Self {
        Self { maintenance: None }
    }

    /// Store `task` and return the handle.
    ///
    /// `task` captures the state it needs. The server does not call it.
    pub fn with_maintenance<F, Fut>(mut self, interval: Duration, task: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.maintenance = Some(Maintenance {
            interval,
            task: Box::new(move || Box::pin(task())),
        });
        self
    }

    /// Take the stored task. The server does not call this.
    pub fn into_maintenance(self) -> Option<Maintenance> {
        self.maintenance
    }
}

/// One maintenance task stored by [`PluginHandle::with_maintenance`].
pub struct Maintenance {
    interval: Duration,
    task: Box<dyn Fn() -> MaintenanceFuture + Send + Sync>,
}

impl Maintenance {
    /// Delay between runs.
    pub fn interval(&self) -> Duration {
        self.interval
    }

    /// Start one run. The caller owns the schedule.
    pub fn run(&self) -> MaintenanceFuture {
        (self.task)()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    use serde_json::{Value, json};

    use super::{BoxedPlugin, PluginError, PluginHandle, ServerPlugin};
    use crate::RpcServer;

    struct PingPlugin;

    impl ServerPlugin for PingPlugin {
        const NAME: &'static str = "ping";

        async fn install(self, server: &RpcServer) -> Result<PluginHandle, PluginError> {
            server
                .register("ping_plugin", |_params| async { Ok(json!("pong")) })
                .map_err(PluginError::Registration)?;
            Ok(PluginHandle::new())
        }
    }

    #[tokio::test]
    async fn plugin_name_is_not_the_method_and_ping_returns_pong() {
        assert_ne!(PingPlugin::NAME, "ping_plugin");
        let server = RpcServer::new();
        BoxedPlugin::new(PingPlugin).install(&server).await.unwrap();
        let response = server
            .handle_bytes(br#"{"jsonrpc":"2.0","method":"ping_plugin","id":1}"#)
            .await
            .unwrap();
        let value: Value = serde_json::from_slice(&response).unwrap();
        assert_eq!(value["result"], json!("pong"));
    }

    #[test]
    fn maintenance_is_stored_and_not_started() {
        let started = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&started);
        let handle =
            PluginHandle::new().with_maintenance(std::time::Duration::from_secs(30), move || {
                let flag = Arc::clone(&flag);
                async move {
                    flag.store(true, Ordering::Relaxed);
                }
            });
        let job = handle.into_maintenance().expect("maintenance");
        assert_eq!(job.interval(), std::time::Duration::from_secs(30));
        assert!(!started.load(Ordering::Relaxed));
    }
}
