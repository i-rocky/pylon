use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

const HELM_IMAGE: &str = "alpine/helm:4.3.0";
const CHART_PATH: &str = "deploy/helm/pylon";

const CI_VALUES: &str = "\
apps:
  - name: ci
    id: ci
    key: ci-key
    secret: ci-secret
    capacity: 1000
    client_messages_enabled: false
    enabled: true
    webhooks: []
";

struct TempValues {
    path: PathBuf,
    rel: String,
}

impl TempValues {
    fn write(root: &Path, name: &str, contents: &str) -> Result<Self, String> {
        let path = root.join(name);
        fs::write(&path, contents).map_err(|e| format!("failed to write {name}: {e}"))?;
        Ok(Self {
            path,
            rel: name.to_string(),
        })
    }
}

impl Drop for TempValues {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

pub fn run(root: &Path) -> Result<(), String> {
    let ci = TempValues::write(root, ".ci-values.yaml.tmp", CI_VALUES)?;

    helm_ok(root, &["lint", CHART_PATH, "-f", &ci.rel])?;

    let default = helm_ok(root, &["template", "pylon", CHART_PATH, "-f", &ci.rel])?;
    assert_line(&default, "kind: Secret", "default render has no Secret")?;
    assert_contains(&default, "apps.json:", "the Secret carries no apps.json")?;
    assert_no_line(&default, "kind: ConfigMap", "a ConfigMap is still rendered")?;

    let existing = helm_ok(
        root,
        &[
            "template",
            "pylon",
            CHART_PATH,
            "--set",
            "existingSecret=my-secret",
        ],
    )?;
    assert_no_line(
        &existing,
        "kind: Secret",
        "existingSecret must not create a Secret",
    )?;
    assert_contains(
        &existing,
        "secretName: my-secret",
        "existingSecret is not mounted",
    )?;
    assert_no_prefix(
        &existing,
        "            - name: PYLON_REDIS_URL",
        "existingSecret on local adapter must not require redisUrl key",
    )?;
    println!("OK: secret, existingSecret and no-configmap all render as specified");

    assert_line(&default, "  replicas: 1", "default replicaCount is not 1")?;
    assert_no_line(
        &default,
        "kind: PodDisruptionBudget",
        "a PDB rendered for a single replica, which would block every eviction",
    )?;

    let two_err = helm_err(
        root,
        &[
            "template",
            "pylon",
            CHART_PATH,
            "-f",
            &ci.rel,
            "--set",
            "replicaCount=2",
        ],
        "replicaCount=2 on the local adapter should fail the render",
    )?;
    assert_contains(
        &two_err,
        "config.adapter=redis",
        "the multi-replica failure does not name config.adapter=redis",
    )?;

    let hpa_local_err = helm_err(
        root,
        &[
            "template",
            "pylon",
            CHART_PATH,
            "-f",
            &ci.rel,
            "--set",
            "autoscaling.enabled=true",
        ],
        "autoscaling on the local adapter should fail the render",
    )?;
    assert_contains(
        &hpa_local_err,
        "config.adapter=redis",
        "the autoscaling failure does not name config.adapter=redis",
    )?;

    let multi = helm_ok(
        root,
        &[
            "template",
            "pylon",
            CHART_PATH,
            "-f",
            &ci.rel,
            "--set",
            "replicaCount=2",
            "--set",
            "config.adapter=redis",
        ],
    )?;
    assert_line(
        &multi,
        "  replicas: 2",
        "replicaCount=2 with the redis adapter did not render",
    )?;
    assert_line(
        &multi,
        "kind: PodDisruptionBudget",
        "no PDB rendered for two replicas",
    )?;
    assert_contains(&multi, "minAvailable: 1", "PDB minAvailable is not 1")?;

    let hpa = helm_ok(
        root,
        &[
            "template",
            "pylon",
            CHART_PATH,
            "-f",
            &ci.rel,
            "--set",
            "autoscaling.enabled=true",
            "--set",
            "config.adapter=redis",
        ],
    )?;
    assert_line(
        &hpa,
        "kind: HorizontalPodAutoscaler",
        "no HPA rendered with autoscaling on the redis adapter",
    )?;
    assert_line(
        &hpa,
        "kind: PodDisruptionBudget",
        "no PDB rendered with autoscaling on the redis adapter",
    )?;
    assert_no_prefix(
        &hpa,
        "  replicas:",
        "spec.replicas must be omitted when autoscaling is enabled",
    )?;

    let nopdb = helm_ok(
        root,
        &[
            "template",
            "pylon",
            CHART_PATH,
            "-f",
            &ci.rel,
            "--set",
            "replicaCount=2",
            "--set",
            "config.adapter=redis",
            "--set",
            "podDisruptionBudget.enabled=false",
        ],
    )?;
    assert_no_line(
        &nopdb,
        "kind: PodDisruptionBudget",
        "PDB rendered while disabled",
    )?;
    println!("OK: one replica by default, multi-replica and autoscaling need the redis adapter, the PDB exists only when more than one pod can");

    check_large_numbers(root, &ci)?;
    check_pdb_percent(root, &ci)?;
    check_tag_forms(root, &ci)?;
    check_verbatim_strings(root, &ci)?;
    check_secret_guard(root, &ci, &existing)?;
    check_termination_grace(root, &ci, &default)?;

    Ok(())
}

fn check_large_numbers(root: &Path, ci: &TempValues) -> Result<(), String> {
    let bignum_file = TempValues::write(
        root,
        ".bignum-values.yaml.tmp",
        "\
image:
  tag: 2147483648
config:
  adapter: redis
  workers: 2147483648
  memoryBudgetBytes: 2147483648
  shutdownPredrainsMs: 2147483648
  shutdownGraceMs: 2147483648
  redisPrefix: 2147483648
replicaCount: 2147483648
autoscaling:
  enabled: true
  minReplicas: 2147483648
  maxReplicas: 2147483648
  targetCPUUtilizationPercentage: 2147483648
  targetMemoryUtilizationPercentage: 2147483648
service:
  port: 2147483648
",
    )?;
    let bignum = helm_ok(
        root,
        &[
            "template",
            "pylon",
            CHART_PATH,
            "-f",
            &bignum_file.rel,
            "-f",
            &ci.rel,
        ],
    )?;
    assert_env_value(
        &bignum,
        "PYLON_MEMORY_BUDGET_BYTES",
        "\"2147483648\"",
        "memoryBudgetBytes did not render as a plain integer",
    )?;
    assert_contains(
        &bignum,
        "image: \"ghcr.io/i-rocky/pylon:2147483648\"",
        "image.tag did not render as a plain integer",
    )?;
    assert_env_value(
        &bignum,
        "PYLON_REDIS_PREFIX",
        "\"2147483648\"",
        "redisPrefix did not render as a plain integer",
    )?;
    if bignum.contains("e+") {
        return Err("rendered chart contains scientific notation".into());
    }
    println!("OK: large numeric overrides render as plain integers, no scientific notation");
    Ok(())
}

fn check_pdb_percent(root: &Path, ci: &TempValues) -> Result<(), String> {
    let out = helm_ok(
        root,
        &[
            "template",
            "pylon",
            CHART_PATH,
            "-f",
            &ci.rel,
            "--set",
            "replicaCount=2",
            "--set",
            "config.adapter=redis",
            "--set-string",
            "podDisruptionBudget.minAvailable=50%",
        ],
    )?;
    assert_line(
        &out,
        "  minAvailable: 50%",
        "PDB minAvailable percentage override did not render exactly",
    )?;
    println!("OK: PDB minAvailable percentage override renders exactly");
    Ok(())
}

fn check_tag_forms(root: &Path, ci: &TempValues) -> Result<(), String> {
    let cases = [
        (
            "image:\n  tag: 20240115\n",
            "image: \"ghcr.io/i-rocky/pylon:20240115\"",
        ),
        (
            "image:\n  tag: \"007\"\n",
            "image: \"ghcr.io/i-rocky/pylon:007\"",
        ),
        (
            "image:\n  tag: 1.10\n",
            "image: \"ghcr.io/i-rocky/pylon:1.1\"",
        ),
        (
            "image:\n  tag: 1.2.3\n",
            "image: \"ghcr.io/i-rocky/pylon:1.2.3\"",
        ),
        (
            "image:\n  tag: latest\n",
            "image: \"ghcr.io/i-rocky/pylon:latest\"",
        ),
    ];
    for (yaml, expected) in cases {
        let f = TempValues::write(root, ".tagform-values.yaml.tmp", yaml)?;
        let out = helm_ok(
            root,
            &["template", "pylon", CHART_PATH, "-f", &f.rel, "-f", &ci.rel],
        )?;
        assert_contains(&out, expected, &format!("expected {expected}"))?;
    }

    let tag_default = helm_ok(root, &["template", "pylon", CHART_PATH, "-f", &ci.rel])?;
    assert_contains(
        &tag_default,
        "image: \"ghcr.io/i-rocky/pylon:0.6.0\"",
        "unset image.tag did not fall through to Chart.AppVersion",
    )?;

    let f = TempValues::write(
        root,
        ".tagform-values.yaml.tmp",
        "config:\n  redisPrefix: 1.5\n",
    )?;
    let out = helm_ok(
        root,
        &["template", "pylon", CHART_PATH, "-f", &f.rel, "-f", &ci.rel],
    )?;
    assert_env_value(
        &out,
        "PYLON_REDIS_PREFIX",
        "\"1.5\"",
        "fractional redisPrefix did not render exactly",
    )?;
    println!(
        "OK: every image.tag form and a fractional redisPrefix render their exact expected string"
    );
    Ok(())
}

fn check_verbatim_strings(root: &Path, ci: &TempValues) -> Result<(), String> {
    let strings_file = TempValues::write(
        root,
        ".strings-values.yaml.tmp",
        "\
config:
  adapter: redis
  workers: four
  memoryBudgetBytes: 2Gi
  shutdownPredrainsMs: 2s
  shutdownGraceMs: 10s
service:
  port: http
autoscaling:
  enabled: true
  minReplicas: one
  maxReplicas: ten
  targetCPUUtilizationPercentage: 70%
  targetMemoryUtilizationPercentage: 80%
",
    )?;
    let strings = helm_ok(
        root,
        &[
            "template",
            "pylon",
            CHART_PATH,
            "-f",
            &strings_file.rel,
            "-f",
            &ci.rel,
        ],
    )?;
    assert_env_value(
        &strings,
        "PYLON_WORKERS",
        "\"four\"",
        "workers 'four' not verbatim",
    )?;
    assert_env_value(
        &strings,
        "PYLON_MEMORY_BUDGET_BYTES",
        "\"2Gi\"",
        "memoryBudgetBytes '2Gi' not verbatim",
    )?;
    assert_env_value(
        &strings,
        "PYLON_SHUTDOWN_PREDRAIN_MS",
        "\"2s\"",
        "shutdownPredrainsMs '2s' not verbatim",
    )?;
    assert_env_value(
        &strings,
        "PYLON_SHUTDOWN_GRACE_MS",
        "\"10s\"",
        "shutdownGraceMs '10s' not verbatim",
    )?;
    assert_line(
        &strings,
        "    - port: http",
        "service.port 'http' not verbatim",
    )?;
    assert_line(
        &strings,
        "  minReplicas: one",
        "minReplicas 'one' not verbatim",
    )?;
    assert_line(
        &strings,
        "  maxReplicas: ten",
        "maxReplicas 'ten' not verbatim",
    )?;
    assert_contains(
        &strings,
        "averageUtilization: 70%",
        "targetCPUUtilizationPercentage '70%' not verbatim",
    )?;
    assert_contains(
        &strings,
        "averageUtilization: 80%",
        "targetMemoryUtilizationPercentage '80%' not verbatim",
    )?;
    if strings.contains("value: \"0\"") {
        return Err("an unparseable value was silently rendered as 0".into());
    }

    let replica_str = TempValues::write(
        root,
        ".replica-str-values.yaml.tmp",
        "replicaCount: two\nconfig:\n  adapter: redis\n",
    )?;
    let out = helm_ok(
        root,
        &[
            "template",
            "pylon",
            CHART_PATH,
            "-f",
            &replica_str.rel,
            "-f",
            &ci.rel,
        ],
    )?;
    assert_line(&out, "  replicas: two", "replicaCount 'two' not verbatim")?;

    let fraction_file = TempValues::write(
        root,
        ".fraction-values.yaml.tmp",
        "replicaCount: 2.5\nconfig:\n  adapter: redis\n",
    )?;
    let fraction = helm_ok(
        root,
        &[
            "template",
            "pylon",
            CHART_PATH,
            "-f",
            &fraction_file.rel,
            "-f",
            &ci.rel,
        ],
    )?;
    assert_line(
        &fraction,
        "  replicas: 2.5",
        "replicaCount 2.5 was truncated or altered instead of passed through",
    )?;
    println!("OK: unparseable and fractional numeric values reach the manifest verbatim instead of becoming 0");
    Ok(())
}

fn check_secret_guard(root: &Path, ci: &TempValues, existing: &str) -> Result<(), String> {
    let placeholder = helm_err(
        root,
        &["template", "pylon", CHART_PATH],
        "the default CHANGE_ME secret should fail the render",
    )?;
    assert_contains(
        &placeholder,
        "apps[0].secret",
        "the placeholder failure does not name apps[0].secret",
    )?;

    let empty = helm_err(
        root,
        &[
            "template",
            "pylon",
            CHART_PATH,
            "-f",
            &ci.rel,
            "--set",
            "apps[0].secret=",
        ],
        "an empty secret should fail the render",
    )?;
    assert_contains(
        &empty,
        "apps[0].secret",
        "the empty-secret failure does not name apps[0].secret",
    )?;

    let second = helm_err(
        root,
        &[
            "template",
            "pylon",
            CHART_PATH,
            "-f",
            &ci.rel,
            "--set",
            "apps[1].name=b",
            "--set",
            "apps[1].id=b",
            "--set",
            "apps[1].key=b-key",
            "--set",
            "apps[1].secret=CHANGE_ME",
        ],
        "a placeholder in the second app should fail the render",
    )?;
    assert_contains(
        &second,
        "apps[1].secret",
        "the second-app failure does not name apps[1].secret",
    )?;

    assert_line(
        existing,
        "kind: Deployment",
        "existingSecret render without any apps value did not produce the Deployment",
    )?;
    println!("OK: the chart refuses an empty or CHANGE_ME app secret and renders only real ones or an existingSecret");
    Ok(())
}

fn check_termination_grace(root: &Path, ci: &TempValues, default: &str) -> Result<(), String> {
    assert_contains(
        default,
        "terminationGracePeriodSeconds: 30",
        "default should floor terminationGracePeriodSeconds at 30",
    )?;

    let raised = helm_ok(
        root,
        &[
            "template",
            "pylon",
            CHART_PATH,
            "-f",
            &ci.rel,
            "--set",
            "config.shutdownGraceMs=30000",
        ],
    )?;
    assert_contains(
        &raised,
        "terminationGracePeriodSeconds: 38",
        "shutdownGraceMs=30000 should derive terminationGracePeriodSeconds 38",
    )?;

    let zero = helm_ok(
        root,
        &[
            "template",
            "pylon",
            CHART_PATH,
            "-f",
            &ci.rel,
            "--set",
            "config.terminationGracePeriodSeconds=0",
        ],
    )?;
    assert_contains(
        &zero,
        "terminationGracePeriodSeconds: 30",
        "terminationGracePeriodSeconds=0 should derive 30",
    )?;

    let override_out = helm_ok(
        root,
        &[
            "template",
            "pylon",
            CHART_PATH,
            "-f",
            &ci.rel,
            "--set",
            "config.terminationGracePeriodSeconds=60",
        ],
    )?;
    assert_contains(
        &override_out,
        "terminationGracePeriodSeconds: 60",
        "explicit sufficient terminationGracePeriodSeconds should be honored",
    )?;

    let atmin = helm_ok(
        root,
        &[
            "template",
            "pylon",
            CHART_PATH,
            "-f",
            &ci.rel,
            "--set",
            "config.terminationGracePeriodSeconds=13",
        ],
    )?;
    assert_contains(
        &atmin,
        "terminationGracePeriodSeconds: 13",
        "terminationGracePeriodSeconds=13 should be honored",
    )?;

    let belowmin = helm_err(
        root,
        &[
            "template",
            "pylon",
            CHART_PATH,
            "-f",
            &ci.rel,
            "--set",
            "config.terminationGracePeriodSeconds=12",
        ],
        "terminationGracePeriodSeconds=12 should fail the render",
    )?;
    assert_contains(
        &belowmin,
        "too small",
        "below-minimum failure missing 'too small'",
    )?;

    let negative = helm_err(
        root,
        &[
            "template",
            "pylon",
            CHART_PATH,
            "-f",
            &ci.rel,
            "--set",
            "config.terminationGracePeriodSeconds=-5",
        ],
        "terminationGracePeriodSeconds=-5 should fail the render",
    )?;
    assert_contains(&negative, "-5", "negative-override failure missing '-5'")?;

    let unparseable = helm_err(
        root,
        &[
            "template",
            "pylon",
            CHART_PATH,
            "-f",
            &ci.rel,
            "--set-string",
            "config.terminationGracePeriodSeconds=60s",
        ],
        "terminationGracePeriodSeconds=60s should fail the render",
    )?;
    assert_contains(
        &unparseable,
        "60s",
        "unparseable-override failure missing '60s'",
    )?;
    println!("OK: terminationGracePeriodSeconds derivation, floor, override, boundary and failure cells render as specified");
    Ok(())
}

fn helm_raw(root: &Path, args: &[&str]) -> Result<std::process::Output, String> {
    let mount = format!("{}:/apps", root.display());
    Command::new("docker")
        .args(["run", "--rm", "-v", &mount, "-w", "/apps", HELM_IMAGE])
        .args(args)
        .output()
        .map_err(|e| format!("failed to run docker helm: {e}"))
}

fn helm_ok(root: &Path, args: &[&str]) -> Result<String, String> {
    let out = helm_raw(root, args)?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        let stdout = String::from_utf8_lossy(&out.stdout);
        return Err(format!(
            "helm {:?} failed ({}): {stdout}{stderr}",
            args, out.status
        ));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

fn helm_err(root: &Path, args: &[&str], msg: &str) -> Result<String, String> {
    let out = helm_raw(root, args)?;
    if out.status.success() {
        return Err(msg.to_string());
    }
    let mut combined = String::from_utf8_lossy(&out.stdout).into_owned();
    combined.push_str(&String::from_utf8_lossy(&out.stderr));
    Ok(combined)
}

fn assert_contains(haystack: &str, needle: &str, msg: &str) -> Result<(), String> {
    if haystack.contains(needle) {
        Ok(())
    } else {
        Err(msg.to_string())
    }
}

fn assert_line(haystack: &str, expected: &str, msg: &str) -> Result<(), String> {
    if haystack.lines().any(|l| l == expected) {
        Ok(())
    } else {
        Err(msg.to_string())
    }
}

fn assert_no_line(haystack: &str, forbidden: &str, msg: &str) -> Result<(), String> {
    if haystack.lines().any(|l| l == forbidden) {
        Err(msg.to_string())
    } else {
        Ok(())
    }
}

fn assert_no_prefix(haystack: &str, prefix: &str, msg: &str) -> Result<(), String> {
    if haystack.lines().any(|l| l.starts_with(prefix)) {
        Err(msg.to_string())
    } else {
        Ok(())
    }
}

fn assert_env_value(
    haystack: &str,
    env_name: &str,
    expected_val: &str,
    msg: &str,
) -> Result<(), String> {
    let lines: Vec<&str> = haystack.lines().collect();
    let needle = format!("name: {env_name}");
    let val_needle = format!("value: {expected_val}");
    for pair in lines.windows(2) {
        if pair[0].contains(&needle) && pair[1].contains(&val_needle) {
            return Ok(());
        }
    }
    Err(msg.to_string())
}
