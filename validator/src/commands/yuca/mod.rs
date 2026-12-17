use {
    crate::admin_rpc_service::{self, AdminRpcRequestMetadata},
    clap::{App, Arg, ArgMatches, SubCommand, value_t},
    jsonrpc_core::{Error, Result as RpcResult},
    serde::{Deserialize, Serialize},
    solana_core::yuca_config::{
        DEFAULT_YUCA_BUNDLE_STREAMS, YucaBuilder, YucaConfig, YucaConfigError, YucaControl,
        YucaSessionState,
    },
    solana_gossip::contact_info::Protocol,
    std::{
        fmt::{self, Display},
        net::SocketAddr,
        path::Path,
        sync::Arc,
    },
};

pub fn argument() -> Arg<'static, 'static> {
    Arg::with_name("yuca_builders")
        .long("yuca-builders")
        .value_name("HOST:PORT[,HOST:PORT]")
        .takes_value(true)
        .help(
            "Run the Yuca block builder client against one or two builders, in order of \
             preference: the primary, then the secondary. Plaintext gRPC. Conflicts with \
             --bam-url and --enable-scheduler-bindings",
        )
}

pub fn bundle_streams_argument() -> Arg<'static, 'static> {
    Arg::with_name("yuca_bundle_streams")
        .long("yuca-bundle-streams")
        .value_name("COUNT")
        .takes_value(true)
        .possible_values(&["1", "2", "3", "4"])
        .requires("yuca_builders")
        .help(
            "ForwardBundles streams each Yuca builder session opens [default: 4]. The Block \
             Engine bundles go round robin over the active builder's streams with room",
        )
}

/// Some in Yuca mode: the builders parsed and resolved and the bundle streams, refused as the
/// client refuses them.
pub fn extract_yuca_builders(
    matches: &ArgMatches,
) -> Result<Option<Arc<YucaControl>>, YucaConfigError> {
    let Some(list) = matches.value_of("yuca_builders") else {
        return Ok(None);
    };
    // Clap takes 1 to 4 only.
    let bundle_streams = matches
        .value_of("yuca_bundle_streams")
        .map_or(DEFAULT_YUCA_BUNDLE_STREAMS, |streams| {
            streams.parse().unwrap_or(0)
        });
    let config = YucaConfig::parse(list)?.with_bundle_streams(bundle_streams)?;
    Ok(Some(Arc::new(YucaControl::new(config))))
}

pub fn set_command<'a>() -> App<'a, 'a> {
    SubCommand::with_name("set-yuca-config")
        .about("Change the Yuca client of the running validator")
        .after_help(
            "--disable closes both builder sessions and connects none until --enable; the block \
             and the TPU gossip advertises go back to this validator's own at once. --enable \
             connects both at once. --url closes that builder's session and connects to the new \
             address at once; with one builder configured, --builder 1 adds the secondary. The \
             change is live only: a restart takes --yuca-builders again.",
        )
        .arg(
            Arg::with_name("enable")
                .long("enable")
                .takes_value(false)
                .conflicts_with("disable")
                .help("Run the client: connect to the builders"),
        )
        .arg(
            Arg::with_name("disable")
                .long("disable")
                .takes_value(false)
                .help(
                    "Hold the client off: no session, the block and the TPU are this validator's \
                     own",
                ),
        )
        .arg(
            Arg::with_name("builder")
                .long("builder")
                .value_name("0|1")
                .takes_value(true)
                .possible_values(&["0", "1"])
                .requires("url")
                .help("The builder --url sets: 0 the primary (the default), 1 the secondary"),
        )
        .arg(
            Arg::with_name("url")
                .long("url")
                .value_name("HOST:PORT")
                .takes_value(true)
                .help("The builder's new address, refused if it is the other builder's"),
        )
}

pub fn get_command<'a>() -> App<'a, 'a> {
    SubCommand::with_name("get-yuca-config").about("Show the Yuca client of the running validator")
}

struct SetYucaArgs {
    enable: Option<bool>,
    builder: Option<usize>,
    url: Option<String>,
}

fn set_args(matches: &ArgMatches) -> Result<SetYucaArgs, clap::Error> {
    let enable = if matches.is_present("enable") {
        Some(true)
    } else if matches.is_present("disable") {
        Some(false)
    } else {
        None
    };
    let url = matches.value_of("url").map(str::to_owned);
    if enable.is_none() && url.is_none() {
        return Err(clap::Error::with_description(
            "nothing to change: pass --enable, --disable or --url",
            clap::ErrorKind::MissingRequiredArgument,
        ));
    }
    let builder = matches
        .is_present("builder")
        .then(|| value_t!(matches, "builder", usize))
        .transpose()?;
    Ok(SetYucaArgs {
        enable,
        builder,
        url,
    })
}

pub fn set_execute(matches: &ArgMatches, ledger_path: &Path) -> crate::commands::Result<()> {
    let SetYucaArgs {
        enable,
        builder,
        url,
    } = set_args(matches)?;
    let admin_client = admin_rpc_service::connect(ledger_path);
    let info = admin_rpc_service::runtime().block_on(async move {
        admin_client
            .await?
            .set_yuca_config(enable, builder, url)
            .await
    })?;
    print!("{info}");
    Ok(())
}

pub fn get_execute(ledger_path: &Path) -> crate::commands::Result<()> {
    let admin_client = admin_rpc_service::connect(ledger_path);
    let info = admin_rpc_service::runtime()
        .block_on(async move { admin_client.await?.get_yuca_config().await })?;
    print!("{info}");
    Ok(())
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct YucaBuilderInfo {
    /// As given.
    pub url: String,
    /// As resolved.
    pub addr: SocketAddr,
    pub state: YucaSessionState,
    pub standby: bool,
}

/// What `getYucaConfig` and `setYucaConfig` answer.
#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct YucaInfo {
    pub enabled: bool,
    /// The primary, then the secondary.
    pub builders: Vec<YucaBuilderInfo>,
    pub active: Option<usize>,
    /// What gossip advertises: a builder's TPU or this validator's own. None before start up is
    /// complete.
    pub tpu: Option<SocketAddr>,
    pub tpu_forwards: Option<SocketAddr>,
    /// `ForwardBundles` streams per session.
    pub bundle_streams: usize,
}

fn yuca_control(meta: &AdminRpcRequestMetadata) -> RpcResult<&YucaControl> {
    meta.yuca.as_deref().ok_or_else(|| {
        Error::invalid_params("Yuca is not running: the validator started without --yuca-builders")
    })
}

/// `setYucaConfig`: applies the whole change or none of it.
pub(crate) fn set_config(
    meta: &AdminRpcRequestMetadata,
    enable: Option<bool>,
    builder: Option<usize>,
    url: Option<String>,
) -> RpcResult<YucaInfo> {
    let control = yuca_control(meta)?;
    if enable.is_none() && url.is_none() {
        return Err(Error::invalid_params("nothing to change"));
    }
    if builder.is_some() && url.is_none() {
        return Err(Error::invalid_params("a builder needs its url"));
    }
    let config = url
        .map(|url| YucaBuilder::parse(&url).map(|parsed| (builder.unwrap_or(0), parsed)))
        .transpose()
        .and_then(|builder| control.update(enable, builder))
        .map_err(|err| Error::invalid_params(err.to_string()))?;
    log::info!("yuca config updated: {config:?}");
    Ok(info(meta, control))
}

/// `getYucaConfig`.
pub(crate) fn get_config(meta: &AdminRpcRequestMetadata) -> RpcResult<YucaInfo> {
    Ok(info(meta, yuca_control(meta)?))
}

fn info(meta: &AdminRpcRequestMetadata, control: &YucaControl) -> YucaInfo {
    let config = control.config();
    let status = control.status();
    let contact_info = meta
        .post_init
        .read()
        .unwrap()
        .as_ref()
        .map(|post_init| post_init.cluster_info.my_contact_info());
    YucaInfo {
        enabled: config.enabled,
        builders: config
            .builders
            .iter()
            .zip(status.sessions)
            .map(|(builder, session)| YucaBuilderInfo {
                url: builder.url.clone(),
                addr: builder.addr,
                state: session.state,
                standby: session.standby,
            })
            .collect(),
        active: status.active,
        tpu: contact_info
            .as_ref()
            .and_then(|info| info.tpu(Protocol::QUIC)),
        tpu_forwards: contact_info
            .as_ref()
            .and_then(|info| info.tpu_forwards(Protocol::QUIC)),
        bundle_streams: config.bundle_streams,
    }
}

/// One key=value a line, as the Firedancer client's get-yucacl prints it.
impl Display for YucaInfo {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        writeln!(f, "enabled={}", self.enabled)?;
        for (i, builder) in self.builders.iter().enumerate() {
            writeln!(f, "url{i}={}", builder.url)?;
            writeln!(f, "addr{i}={}", builder.addr)?;
            let state = format!("{:?}", builder.state).to_ascii_lowercase();
            writeln!(f, "state{i}={state}")?;
            writeln!(f, "standby{i}={}", builder.standby)?;
        }
        match self.active {
            Some(active) => writeln!(f, "active={active}")?,
            None => writeln!(f, "active=none")?,
        }
        let addr = |addr: Option<std::net::SocketAddr>| {
            addr.map_or("unknown".to_owned(), |addr| addr.to_string())
        };
        writeln!(f, "tpu={}", addr(self.tpu))?;
        writeln!(f, "tpu_forwards={}", addr(self.tpu_forwards))?;
        writeln!(f, "bundle_streams={}", self.bundle_streams)
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::admin_rpc_service::{AdminRpc, AdminRpcImpl},
        agave_votor::vote_history_storage::NullVoteHistoryStorage,
        arc_swap::ArcSwap,
        jsonrpc_core::MetaIoHandler,
        serde_json::Value,
        solana_core::consensus::tower_storage::NullTowerStorage,
        std::{collections::HashMap, time::SystemTime},
    };

    fn run_matches(args: &[&str]) -> Result<ArgMatches<'static>, clap::Error> {
        App::new("test")
            .arg(argument())
            .arg(bundle_streams_argument())
            .get_matches_from_safe(std::iter::once("test").chain(args.iter().copied()))
    }

    fn set_matches(args: &[&str]) -> Result<ArgMatches<'static>, clap::Error> {
        App::new("test")
            .subcommand(set_command())
            .get_matches_from_safe(
                ["test", "set-yuca-config"]
                    .into_iter()
                    .chain(args.iter().copied()),
            )
            .map(|matches| {
                matches
                    .subcommand_matches("set-yuca-config")
                    .unwrap()
                    .clone()
            })
    }

    #[test]
    fn yuca_builders_argument() {
        assert!(
            extract_yuca_builders(&run_matches(&[]).unwrap())
                .unwrap()
                .is_none()
        );
        let control = extract_yuca_builders(
            &run_matches(&["--yuca-builders", "127.0.0.1:9000,127.0.0.2:9000"]).unwrap(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(control.config().builders.len(), 2);
        assert_eq!(control.config().bundle_streams, 4);
        assert!(matches!(
            extract_yuca_builders(
                &run_matches(&["--yuca-builders", "127.0.0.1:9000,localhost:9000"]).unwrap()
            ),
            Err(YucaConfigError::Duplicate(..))
        ));
    }

    #[test]
    fn yuca_bundle_streams_argument() {
        let builders = ["--yuca-builders", "127.0.0.1:9000"];
        let extract = |streams: &str| {
            extract_yuca_builders(
                &run_matches(&[builders[0], builders[1], "--yuca-bundle-streams", streams])
                    .unwrap(),
            )
            .map(|control| control.unwrap().config().bundle_streams)
        };
        assert_eq!(extract("1"), Ok(1));
        assert_eq!(extract("4"), Ok(4));
        for streams in ["0", "5", "x"] {
            assert!(
                run_matches(&[builders[0], builders[1], "--yuca-bundle-streams", streams]).is_err(),
                "{streams}"
            );
        }
        // Only with builders.
        assert!(run_matches(&["--yuca-bundle-streams", "2"]).is_err());
    }

    #[test]
    fn set_yuca_config_arguments() {
        let args = set_args(&set_matches(&["--disable"]).unwrap()).unwrap();
        assert_eq!(
            (args.enable, args.builder, args.url),
            (Some(false), None, None)
        );

        let args = set_args(
            &set_matches(&["--enable", "--builder", "1", "--url", "127.0.0.1:9000"]).unwrap(),
        )
        .unwrap();
        assert_eq!(
            (args.enable, args.builder, args.url.as_deref()),
            (Some(true), Some(1), Some("127.0.0.1:9000"))
        );

        assert!(set_args(&set_matches(&[]).unwrap()).is_err());
        assert!(set_matches(&["--enable", "--disable"]).is_err());
        assert!(set_matches(&["--builder", "1"]).is_err());
        assert!(set_matches(&["--builder", "2", "--url", "127.0.0.1:9000"]).is_err());
    }

    #[test]
    fn get_yuca_config_output() {
        let info = YucaInfo {
            enabled: true,
            builders: vec![YucaBuilderInfo {
                url: "builder:9000".to_owned(),
                addr: "10.0.0.1:9000".parse().unwrap(),
                state: YucaSessionState::Healthy,
                standby: false,
            }],
            active: Some(0),
            tpu: Some("10.0.0.1:8009".parse().unwrap()),
            tpu_forwards: None,
            bundle_streams: 2,
        };
        assert_eq!(
            info.to_string(),
            concat!(
                "enabled=true\n",
                "url0=builder:9000\n",
                "addr0=10.0.0.1:9000\n",
                "state0=healthy\n",
                "standby0=false\n",
                "active=0\n",
                "tpu=10.0.0.1:8009\n",
                "tpu_forwards=unknown\n",
                "bundle_streams=2\n",
            )
        );
    }

    fn admin_call(yuca: Option<Arc<YucaControl>>, method: &str, params: &str) -> Value {
        let meta = AdminRpcRequestMetadata {
            rpc_addr: None,
            start_time: SystemTime::now(),
            start_progress: Arc::default(),
            validator_exit: Arc::default(),
            validator_exit_backpressure: HashMap::default(),
            authorized_voter_keypairs: Arc::default(),
            tower_storage: Arc::new(NullTowerStorage {}),
            vote_history_storage: Arc::new(NullVoteHistoryStorage::default()),
            post_init: Arc::default(),
            staked_nodes_overrides: Arc::default(),
            rpc_to_plugin_manager_sender: None,
            enable_scheduler_bindings: false,
            bam_url: Arc::new(ArcSwap::from_pointee(None)),
            yuca,
        };
        let mut io = MetaIoHandler::default();
        io.extend_with(AdminRpcImpl.to_delegate());
        let request =
            format!(r#"{{"jsonrpc":"2.0","id":1,"method":"{method}","params":{params}}}"#);
        serde_json::from_str(&io.handle_request_sync(&request, meta).unwrap()).unwrap()
    }

    fn error(response: Value) -> String {
        response["error"]["message"].as_str().unwrap().to_owned()
    }

    fn info(response: Value) -> YucaInfo {
        serde_json::from_value(response["result"].clone()).unwrap()
    }

    #[test]
    fn admin_rpc_yuca_config() {
        assert!(error(admin_call(None, "getYucaConfig", "[]")).starts_with("Yuca is not running"));

        let control = Arc::new(YucaControl::new(
            YucaConfig::parse("127.0.0.1:9000").unwrap(),
        ));
        let call = |method: &str, params: &str| admin_call(Some(control.clone()), method, params);

        let got = info(call("getYucaConfig", "[]"));
        assert!(got.enabled);
        assert_eq!(got.builders.len(), 1);
        assert_eq!(got.builders[0].url, "127.0.0.1:9000");
        assert_eq!(got.builders[0].state, YucaSessionState::Disconnected);
        assert_eq!((got.active, got.tpu), (None, None));
        assert_eq!(got.bundle_streams, 4);

        assert_eq!(
            error(call("setYucaConfig", "[null, null, null]")),
            "nothing to change"
        );
        assert_eq!(
            error(call("setYucaConfig", "[true, 1, null]")),
            "a builder needs its url"
        );
        // The other builder's address, by another name, refuses the whole request.
        assert!(
            error(call("setYucaConfig", r#"[false, 1, "localhost:9000"]"#))
                .contains("are the same builder")
        );
        assert!(info(call("getYucaConfig", "[]")).enabled);

        let set = info(call("setYucaConfig", r#"[false, 1, "127.0.0.2:9000"]"#));
        assert!(!set.enabled);
        assert_eq!(set.builders.len(), 2);
        assert_eq!(set.builders[1].addr, "127.0.0.2:9000".parse().unwrap());
        assert_eq!(set, info(call("getYucaConfig", "[]")));

        assert_eq!(
            error(call("setBamUrl", r#"["http://127.0.0.1:50055"]"#)),
            "BAM conflicts with Yuca"
        );
    }
}
