//! The patched proxy chassis must work without linking or accepting YAML.

use pingora::server::{
    Server,
    configuration::{Opt, RuntimeMetricsPollTimeHistogramScale, ServerConf},
};
use std::path::Path;
use std::time::Duration;

#[test]
fn yaml_loaders_fail_before_reading_or_reflecting_input() {
    let secret = "YAML_SECRET_SENTINEL";
    let error = ServerConf::from_yaml(secret).unwrap_err().to_string();
    assert!(error.contains("YAML configuration is disabled"));
    assert!(!error.contains(secret));
    let missing = "/nonexistent/openradis-config-sentinel.yaml";
    let error = ServerConf::load_from_yaml(missing).unwrap_err().to_string();
    assert!(error.contains("YAML configuration is disabled"));
    assert!(!error.contains(missing));
    let opt = Opt {
        conf: Some(missing.into()),
        ..Opt::default()
    };
    assert!(ServerConf::load_yaml_with_opt_override(&opt).is_err());
    assert!(Server::new(Some(opt)).is_err());
}

#[test]
fn default_constructors_preserve_the_complete_configuration() {
    let expected = ServerConf {
        version: 1,
        ..ServerConf::default()
    };
    assert_eq!(ServerConf::new().unwrap(), expected);
    for opt in [None, Some(Opt::default())] {
        assert_eq!(*Server::new(opt).unwrap().configuration, expected);
    }
    let opt = Opt {
        daemon: true,
        ..Opt::default()
    };
    assert!(ServerConf::new_with_opt_override(&opt).unwrap().daemon);
}

#[test]
fn programmatic_configuration_and_runtime_options_are_preserved() {
    let config = ServerConf {
        threads: 3,
        working_directory: Some("/var/lib/pingora".into()),
        runtime_enable_alt_timer: true,
        runtime_metrics_poll_time_histogram: true,
        runtime_metrics_poll_time_histogram_scale: Some(RuntimeMetricsPollTimeHistogramScale::Log),
        runtime_metrics_poll_time_histogram_resolution_micros: Some(20),
        runtime_metrics_poll_time_histogram_buckets: Some(16),
        max_blocking_threads: Some(64),
        blocking_threads_ttl_seconds: Some(30),
        fast_timeout_to_tokio_threshold_seconds: None,
        ..ServerConf::default()
    }
    .validate()
    .unwrap();
    let server = Server::new_with_opt_and_conf(Opt::default(), config);
    let config = &server.configuration;
    assert_eq!(config.threads, 3);
    assert_eq!(
        config.working_directory.as_deref(),
        Some(Path::new("/var/lib/pingora"))
    );
    assert_eq!(config.max_blocking_threads, Some(64));
    assert_eq!(config.blocking_threads_ttl_seconds, Some(30));
    assert_eq!(config.fast_timeout_to_tokio_threshold_seconds, None);
    let opts = config.runtime_opts();
    assert!(opts.enable_alt_timer);
    assert!(opts.metrics.poll_time_histogram);
    assert_eq!(
        opts.metrics.poll_time_histogram_scale,
        Some(RuntimeMetricsPollTimeHistogramScale::Log)
    );
    assert_eq!(
        opts.metrics.poll_time_histogram_resolution,
        Some(Duration::from_micros(20))
    );
    assert_eq!(opts.metrics.poll_time_histogram_buckets, Some(16));
}

#[test]
fn invalid_thread_and_histogram_settings_still_fail_validation() {
    for config in [
        ServerConf {
            max_blocking_threads: Some(0),
            ..ServerConf::default()
        },
        ServerConf {
            runtime_metrics_poll_time_histogram_resolution_micros: Some(0),
            ..ServerConf::default()
        },
        ServerConf {
            runtime_metrics_poll_time_histogram_buckets: Some(0),
            ..ServerConf::default()
        },
        ServerConf {
            runtime_metrics_poll_time_histogram_buckets: Some(1025),
            ..ServerConf::default()
        },
    ] {
        assert!(config.validate().is_err());
    }
}

#[test]
fn connection_offload_settings_still_apply() {
    let mut config = ServerConf {
        upstream_connect_offload_threadpools: Some(2),
        upstream_connect_offload_thread_per_pool: Some(3),
        downstream_tls_offload_threadpools: Some(4),
        downstream_tls_offload_thread_per_pool: Some(5),
        ..ServerConf::default()
    };
    assert_eq!(config.upstream_connect_offload_threadpool(), Some((2, 3)));
    assert_eq!(config.downstream_tls_offload_threadpool(), Some((4, 5)));
    config.upstream_connect_offload_thread_per_pool = Some(0);
    config.downstream_tls_offload_threadpools = Some(0);
    assert_eq!(config.upstream_connect_offload_threadpool(), None);
    assert_eq!(config.downstream_tls_offload_threadpool(), None);
}
