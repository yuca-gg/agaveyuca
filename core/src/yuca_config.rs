//! The builders the Yuca client connects to: set at boot by `--yuca-builders` and at run
//! time by the admin RPC, which also reads the status the connection publishes here.
//!
//! Yuca mode is fixed at boot: `ValidatorConfig::yuca` is `Some` exactly when
//! `--yuca-builders` was given. The Yuca connection then drives the BAM path
//! (`bam_enabled`, `bam_tpu_info`, the BAM scheduler) in place of `BamManager`, so the mode
//! excludes BAM and external scheduler bindings.

use {
    arc_swap::ArcSwap,
    serde::{Deserialize, Serialize},
    std::{
        net::{IpAddr, SocketAddr, ToSocketAddrs},
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
    },
    thiserror::Error,
};

/// The primary and the secondary.
pub const MAX_YUCA_BUILDERS: usize = 2;
/// `ForwardBundles` streams per session, at most: the builder takes 4.
pub const MAX_YUCA_BUNDLE_STREAMS: usize = 4;
/// `ForwardBundles` streams per session without `--yuca-bundle-streams`.
pub const DEFAULT_YUCA_BUNDLE_STREAMS: usize = 4;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum YucaConfigError {
    #[error("builder `{0}`: expected host:port, the builder speaks plaintext gRPC")]
    Format(String),
    #[error("builder `{0}`: cannot resolve it to an IPv4 address")]
    Resolve(String),
    #[error("builder `{0}`: {1} is no builder address (0.0.0.0, multicast, broadcast or port 0)")]
    Address(String, SocketAddr),
    #[error("one or two builders expected, got {0}")]
    Count(usize),
    #[error("builders `{0}` and `{1}` are the same builder")]
    Duplicate(String, String),
    #[error("builder {0} out of range: 0 is the primary, 1 the secondary")]
    Index(usize),
    #[error("{0} bundle streams: 1 to {MAX_YUCA_BUNDLE_STREAMS} per builder")]
    BundleStreams(usize),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct YucaBuilder {
    /// `host:port` as the operator gave it, the gRPC authority.
    pub url: String,
    /// Resolved once, IPv4.
    pub addr: SocketAddr,
}

impl YucaBuilder {
    /// Parses and resolves `host:port`, refusing what a builder cannot be.
    pub fn parse(url: &str) -> Result<Self, YucaConfigError> {
        let url = url.trim();
        let format_error = || YucaConfigError::Format(url.to_owned());
        if url.contains("://") {
            return Err(format_error());
        }
        let (host, port) = url.rsplit_once(':').ok_or_else(format_error)?;
        let port = port.parse::<u16>().map_err(|_| format_error())?;
        if host.is_empty() {
            return Err(format_error());
        }
        let addr = (host, port)
            .to_socket_addrs()
            .ok()
            .and_then(|mut addrs| addrs.find(SocketAddr::is_ipv4))
            .ok_or_else(|| YucaConfigError::Resolve(url.to_owned()))?;
        let usable = match addr.ip() {
            IpAddr::V4(ip) => !ip.is_unspecified() && !ip.is_multicast() && !ip.is_broadcast(),
            IpAddr::V6(_) => false,
        };
        if !usable || addr.port() == 0 {
            return Err(YucaConfigError::Address(url.to_owned(), addr));
        }
        Ok(Self {
            url: url.to_owned(),
            addr,
        })
    }

    /// A builder keeps one session per validator identity, so two names for one builder would
    /// have the sessions replace each other.
    fn check_distinct(&self, other: &Self) -> Result<(), YucaConfigError> {
        if self.url.eq_ignore_ascii_case(&other.url) || self.addr == other.addr {
            return Err(YucaConfigError::Duplicate(
                self.url.clone(),
                other.url.clone(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct YucaConfig {
    /// Disabled: no session, the block and the TPU are this validator's own.
    pub enabled: bool,
    /// One or two, distinct, in order of preference.
    pub builders: Vec<YucaBuilder>,
    /// By builder index, how many times the admin RPC set it: its session reconnects on each,
    /// to the same address included.
    pub builder_updates: [u64; MAX_YUCA_BUILDERS],
    /// `ForwardBundles` streams each session opens, fixed at boot.
    pub bundle_streams: usize,
}

impl YucaConfig {
    /// Parses `--yuca-builders host:port[,host:port]`.
    pub fn parse(list: &str) -> Result<Self, YucaConfigError> {
        let builders = list
            .split(',')
            .map(YucaBuilder::parse)
            .collect::<Result<Vec<_>, _>>()?;
        if builders.len() > MAX_YUCA_BUILDERS {
            return Err(YucaConfigError::Count(builders.len()));
        }
        if let [primary, secondary] = builders.as_slice() {
            primary.check_distinct(secondary)?;
        }
        Ok(Self {
            enabled: true,
            builders,
            builder_updates: [0; MAX_YUCA_BUILDERS],
            bundle_streams: DEFAULT_YUCA_BUNDLE_STREAMS,
        })
    }

    /// `--yuca-bundle-streams`: 1 to [`MAX_YUCA_BUNDLE_STREAMS`].
    pub fn with_bundle_streams(self, bundle_streams: usize) -> Result<Self, YucaConfigError> {
        if !(1..=MAX_YUCA_BUNDLE_STREAMS).contains(&bundle_streams) {
            return Err(YucaConfigError::BundleStreams(bundle_streams));
        }
        Ok(Self {
            bundle_streams,
            ..self
        })
    }

    /// Sets builder `index`; index 1 with one builder adds the secondary.
    fn with_builder(&self, index: usize, builder: YucaBuilder) -> Result<Self, YucaConfigError> {
        if index >= MAX_YUCA_BUILDERS || index > self.builders.len() {
            return Err(YucaConfigError::Index(index));
        }
        for (i, other) in self.builders.iter().enumerate() {
            if i != index {
                other.check_distinct(&builder)?;
            }
        }
        let mut config = self.clone();
        if index == config.builders.len() {
            config.builders.push(builder);
        } else {
            config.builders[index] = builder;
        }
        config.builder_updates[index] += 1;
        Ok(config)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum YucaSessionState {
    #[default]
    Disconnected,
    Connecting,
    Authenticating,
    /// The builder accepted the proof.
    Live,
    /// Live, and its config came on this connection: it can be the active one.
    Healthy,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct YucaSessionStatus {
    pub state: YucaSessionState,
    /// Its last heartbeat said standby.
    pub standby: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct YucaStatus {
    /// By builder index.
    pub sessions: [YucaSessionStatus; MAX_YUCA_BUILDERS],
    /// The builder building, if any.
    pub active: Option<usize>,
}

/// Shared by the admin RPC, which changes the config, and the connection, which follows the
/// config and publishes its status.
pub struct YucaControl {
    config: ArcSwap<YucaConfig>,
    status: ArcSwap<YucaStatus>,
    /// The connection forwards this validator's own transactions to the active builder, which
    /// owns the block and takes them.
    forwards_txns: AtomicBool,
}

impl YucaControl {
    pub fn new(config: YucaConfig) -> Self {
        Self {
            config: ArcSwap::from_pointee(config),
            status: ArcSwap::default(),
            forwards_txns: AtomicBool::new(false),
        }
    }

    pub fn forwards_txns(&self) -> bool {
        self.forwards_txns.load(Ordering::Relaxed)
    }

    pub fn set_forwards_txns(&self, forwards: bool) {
        self.forwards_txns.store(forwards, Ordering::Relaxed);
    }

    /// Every update stores a new `Arc`, even one that changes nothing.
    pub fn config(&self) -> Arc<YucaConfig> {
        self.config.load_full()
    }

    pub fn status(&self) -> Arc<YucaStatus> {
        self.status.load_full()
    }

    pub fn set_status(&self, status: YucaStatus) {
        self.status.store(Arc::new(status));
    }

    /// Applies the whole change or none of it, and returns the config now in force.
    pub fn update(
        &self,
        enable: Option<bool>,
        builder: Option<(usize, YucaBuilder)>,
    ) -> Result<Arc<YucaConfig>, YucaConfigError> {
        loop {
            let current = self.config.load_full();
            let mut config = match &builder {
                Some((index, builder)) => current.with_builder(*index, builder.clone())?,
                None => current.as_ref().clone(),
            };
            if let Some(enable) = enable {
                config.enabled = enable;
            }
            let config = Arc::new(config);
            let previous = self.config.compare_and_swap(&current, config.clone());
            if Arc::ptr_eq(&previous, &current) {
                return Ok(config);
            }
        }
    }
}

/// What refuses to boot with Yuca: both it and BAM, or external scheduler bindings, would
/// drive the block.
pub fn startup_conflict(yuca: bool, bam: bool, scheduler_bindings: bool) -> Option<&'static str> {
    match (yuca, bam, scheduler_bindings) {
        (true, true, _) => Some("Yuca conflicts with BAM"),
        (true, _, true) => Some("Yuca conflicts with external scheduler bindings"),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn builder(url: &str) -> YucaBuilder {
        YucaBuilder::parse(url).unwrap()
    }

    #[test]
    fn parses_one_or_two_builders() {
        let config = YucaConfig::parse("127.0.0.1:9000").unwrap();
        assert!(config.enabled);
        assert_eq!(config.builders, [builder("127.0.0.1:9000")]);
        assert_eq!(
            config.builders[0].addr,
            "127.0.0.1:9000".parse::<SocketAddr>().unwrap()
        );

        let config = YucaConfig::parse(" 127.0.0.1:9000 , 127.0.0.2:9000").unwrap();
        assert_eq!(
            config.builders,
            [builder("127.0.0.1:9000"), builder("127.0.0.2:9000")]
        );
        assert_eq!(config.builders[1].url, "127.0.0.2:9000");

        assert_eq!(
            YucaConfig::parse("127.0.0.1:1,127.0.0.2:1,127.0.0.3:1"),
            Err(YucaConfigError::Count(3))
        );
    }

    #[test]
    fn refuses_what_a_builder_cannot_be() {
        for url in [
            "",
            "127.0.0.1",
            ":9000",
            "127.0.0.1:",
            "127.0.0.1:x",
            "127.0.0.1:65536",
            "http://127.0.0.1:9000",
            "https://127.0.0.1:9000",
        ] {
            assert_eq!(
                YucaBuilder::parse(url),
                Err(YucaConfigError::Format(url.to_owned())),
                "{url}"
            );
        }
        for url in [
            "0.0.0.0:9000",
            "224.0.0.1:9000",
            "255.255.255.255:9000",
            "127.0.0.1:0",
        ] {
            assert!(
                matches!(YucaBuilder::parse(url), Err(YucaConfigError::Address(..))),
                "{url}"
            );
        }
        assert_eq!(
            YucaBuilder::parse("[::1]:9000"),
            Err(YucaConfigError::Resolve("[::1]:9000".to_owned()))
        );
        assert_eq!(
            YucaConfig::parse("127.0.0.1:9000,"),
            Err(YucaConfigError::Format(String::new()))
        );
    }

    #[test]
    fn bundle_streams_one_to_four() {
        let config = YucaConfig::parse("127.0.0.1:9000").unwrap();
        assert_eq!(config.bundle_streams, 4);
        for streams in [1, 4] {
            assert_eq!(
                config
                    .clone()
                    .with_bundle_streams(streams)
                    .unwrap()
                    .bundle_streams,
                streams
            );
        }
        for streams in [0, 5] {
            assert_eq!(
                config.clone().with_bundle_streams(streams),
                Err(YucaConfigError::BundleStreams(streams))
            );
        }
        // The admin RPC keeps them.
        let control = YucaControl::new(config.with_bundle_streams(3).unwrap());
        control.update(Some(false), None).unwrap();
        assert_eq!(control.config().bundle_streams, 3);
    }

    #[test]
    fn refuses_one_builder_twice() {
        // By name.
        assert_eq!(
            YucaConfig::parse("127.0.0.1:9000,127.0.0.1:9000"),
            Err(YucaConfigError::Duplicate(
                "127.0.0.1:9000".to_owned(),
                "127.0.0.1:9000".to_owned()
            ))
        );
        // By resolved address.
        assert_eq!(
            YucaConfig::parse("localhost:9000,127.0.0.1:9000"),
            Err(YucaConfigError::Duplicate(
                "localhost:9000".to_owned(),
                "127.0.0.1:9000".to_owned()
            ))
        );
        // Another port is another builder.
        assert!(YucaConfig::parse("127.0.0.1:9000,127.0.0.1:9001").is_ok());
    }

    #[test]
    fn update_applies_all_or_nothing() {
        let control = YucaControl::new(YucaConfig::parse("127.0.0.1:9000").unwrap());

        // The other builder's address is refused, with the enable that came with it.
        assert_eq!(
            control.update(Some(false), Some((1, builder("localhost:9000")))),
            Err(YucaConfigError::Duplicate(
                "127.0.0.1:9000".to_owned(),
                "localhost:9000".to_owned()
            ))
        );
        assert!(control.config().enabled);
        assert_eq!(
            control.update(None, Some((2, builder("127.0.0.2:9000")))),
            Err(YucaConfigError::Index(2))
        );

        // Index 1 with one builder adds the secondary.
        let config = control
            .update(None, Some((1, builder("127.0.0.2:9000"))))
            .unwrap();
        assert_eq!(
            config.builders,
            [builder("127.0.0.1:9000"), builder("127.0.0.2:9000")]
        );

        // Moving the primary onto itself is fine; onto the secondary is not.
        assert!(
            control
                .update(None, Some((0, builder("127.0.0.1:9000"))))
                .is_ok()
        );
        assert!(
            control
                .update(None, Some((0, builder("127.0.0.2:9000"))))
                .is_err()
        );
        let config = control
            .update(Some(false), Some((0, builder("127.0.0.3:9000"))))
            .unwrap();
        assert!(!config.enabled);
        assert_eq!(config.builders[0], builder("127.0.0.3:9000"));
        assert_eq!(control.config(), config);
    }

    #[test]
    fn update_counts_each_builder_set() {
        let control = YucaControl::new(YucaConfig::parse("127.0.0.1:9000").unwrap());
        assert_eq!(control.config().builder_updates, [0, 0]);
        control.update(Some(false), None).unwrap();
        assert_eq!(control.config().builder_updates, [0, 0]);
        // The same address again counts: its session reconnects.
        control
            .update(None, Some((0, builder("127.0.0.1:9000"))))
            .unwrap();
        control
            .update(None, Some((1, builder("127.0.0.2:9000"))))
            .unwrap();
        assert_eq!(control.config().builder_updates, [1, 1]);
        // Refused: not counted.
        assert!(
            control
                .update(None, Some((0, builder("127.0.0.2:9000"))))
                .is_err()
        );
        assert_eq!(control.config().builder_updates, [1, 1]);
    }

    #[test]
    fn yuca_excludes_bam_and_scheduler_bindings() {
        assert_eq!(startup_conflict(false, true, true), None);
        assert_eq!(startup_conflict(true, false, false), None);
        assert!(startup_conflict(true, true, false).is_some());
        assert!(startup_conflict(true, false, true).is_some());
    }
}
