use futures_util::{io::AsyncBufReadExt, SinkExt, StreamExt};
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use k8s_openapi::{
    api::{
        apps::v1::{DaemonSet, Deployment, ReplicaSet, StatefulSet},
        batch::v1::{CronJob, Job},
        core::v1::{
            ConfigMap, Event as CoreEvent, Namespace, Node, PersistentVolumeClaim, Pod, Secret,
            Service,
        },
        networking::v1::Ingress,
    },
    apiextensions_apiserver::pkg::apis::apiextensions::v1::CustomResourceDefinition,
};
use kube::{
    api::{
        Api, ApiResource, AttachParams, DynamicObject, ListParams, LogParams, ResourceExt,
        TerminalSize,
    },
    config::{KubeConfigOptions, Kubeconfig},
    Client, Config, Resource,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    env,
    process::Command,
    sync::{Arc, Mutex, OnceLock},
};
use tauri::{AppHandle, Emitter, State};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;

#[derive(Debug, Serialize)]
struct ClusterContext {
    name: String,
    current: bool,
}

#[derive(Debug, Serialize)]
struct NamespaceSummary {
    name: String,
    status: String,
}

#[derive(Debug, Serialize)]
struct ResourceSummary {
    name: String,
    kind: String,
    namespace: Option<String>,
    ready: Option<String>,
    status: String,
    age: Option<String>,
}

#[derive(Debug, Serialize)]
struct WorkloadDetails {
    name: String,
    kind: String,
    namespace: String,
    age: Option<String>,
    ready: Option<String>,
    status: String,
    images: Vec<String>,
    resource_totals: ResourceTotals,
    labels: Vec<KeyValue>,
    annotations: Vec<KeyValue>,
    pods: Vec<PodDetails>,
    jobs: Vec<ResourceSummary>,
    services: Vec<ServiceDetails>,
    pvcs: Vec<PvcInfo>,
    config_warnings: Vec<ConfigWarning>,
    service_type: Option<String>,
    cluster_ip: Option<String>,
    external_ips: Vec<String>,
    internal_traffic_policy: Option<String>,
    ip_families: Vec<String>,
    service_selector: Vec<KeyValue>,
    service_ports: Vec<ServicePortDetail>,
    pvc_capacity: Option<String>,
    pvc_storage_class: Option<String>,
    pvc_access_modes: Vec<String>,
    pvc_volume_name: Option<String>,
    has_previous_logs: bool,
    default_service_account: bool,
    host_network: bool,
    host_pid: bool,
    host_ipc: bool,
    spread_verdict: Option<String>,
    containers: Vec<ContainerDiagnostics>,
}

#[derive(Debug, Serialize)]
struct ContainerDiagnostics {
    container: String,
    has_readiness_probe: bool,
    has_liveness_probe: bool,
    has_startup_probe: bool,
    privileged: bool,
}

#[derive(Debug, Default, Serialize)]
struct ResourceTotals {
    cpu_requested: String,
    cpu_limited: String,
    memory_requested: String,
    memory_limited: String,
}

#[derive(Debug, Serialize)]
struct ConfigWarning {
    container: String,
    message: String,
}

#[derive(Debug, Serialize)]
struct KeyValue {
    key: String,
    value: String,
}

#[derive(Debug, Serialize)]
struct PodDetails {
    name: String,
    age: Option<String>,
    containers: String,
    restarts: i32,
    status: String,
    has_previous_logs: bool,
    restart_reason: Option<String>,
}

#[derive(Debug, Serialize)]
struct ServiceDetails {
    name: String,
    service_type: String,
    ports: Vec<String>,
}

#[derive(Debug, Serialize)]
struct PvcInfo {
    name: String,
    status: String,
    capacity: String,
    storage_class: String,
    access_modes: Vec<String>,
    mount_paths: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
struct LogLine {
    stream_id: String,
    pod: String,
    container: String,
    line: String,
}

#[derive(Debug, Serialize)]
struct EventSummary {
    event_type: String,
    reason: String,
    message: String,
    count: i32,
    source: String,
    last_seen: String,
}

#[derive(Debug, Serialize)]
struct CrdGroup {
    group: String,
    resources: Vec<CrdResource>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct CrdResource {
    group: String,
    version: String,
    kind: String,
    plural: String,
    scope: String,
    printer_columns: Vec<PrinterColumn>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct PrinterColumn {
    name: String,
    json_path: String,
    priority: Option<i32>,
}

#[derive(Debug, Serialize)]
struct CustomResourceTable {
    title: String,
    count: usize,
    columns: Vec<String>,
    rows: Vec<Vec<String>>,
}

#[derive(Default)]
struct LogStreams(Mutex<HashMap<String, Vec<tauri::async_runtime::JoinHandle<()>>>>);

#[derive(Debug, Serialize)]
struct PortForwardInfo {
    id: String,
    pod_name: String,
    namespace: String,
    local_port: u16,
    remote_port: u16,
    service_name: Option<String>,
}

struct PortForwardHandle {
    local_port: u16,
    pod_name: String,
    namespace: String,
    remote_port: u16,
    service_name: Option<String>,
    task: tauri::async_runtime::JoinHandle<()>,
}

#[derive(Debug, Serialize)]
struct ServicePortDetail {
    port: u16,
    display: String,
}

#[derive(Default)]
struct PortForwards(Mutex<HashMap<String, PortForwardHandle>>);

struct ExecHandle {
    stdin_tx: mpsc::Sender<String>,
    resize_tx: mpsc::Sender<(u16, u16)>,
    task: tauri::async_runtime::JoinHandle<()>,
    pod_name: String,
    namespace: String,
    container: Option<String>,
}

#[derive(Debug, Serialize)]
struct ExecSessionInfo {
    id: String,
    pod_name: String,
    namespace: String,
    container: Option<String>,
}

#[derive(Default, Clone)]
struct ExecSessions(Arc<Mutex<HashMap<String, ExecHandle>>>);

#[derive(Debug, Serialize)]
struct NodeWorkloads {
    deployments: Vec<ResourceSummary>,
    stateful_sets: Vec<ResourceSummary>,
    daemon_sets: Vec<ResourceSummary>,
    jobs: Vec<ResourceSummary>,
    replica_sets: Vec<ResourceSummary>,
    pods: Vec<ResourceSummary>,
    all_pods: Vec<ResourceSummary>,
}

#[derive(Debug, Serialize)]
struct NodePodStats {
    node_name: String,
    pod_count: i32,
    allocatable_pods: Option<i32>,
    capacity_pods: Option<i32>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "lowercase")]
enum ResourceView {
    Applications,
    All,
}

#[tauri::command]
async fn list_contexts() -> Result<Vec<ClusterContext>, String> {
    hydrate_login_shell_environment();
    let kubeconfig = Kubeconfig::read().map_err(read_config_error)?;
    let current = kubeconfig.current_context.clone();

    let mut contexts = kubeconfig
        .contexts
        .into_iter()
        .map(|named_context| {
            let name = named_context.name;
            ClusterContext {
                current: current.as_deref() == Some(name.as_str()),
                name,
            }
        })
        .collect::<Vec<_>>();

    contexts.sort_by(|left, right| left.name.cmp(&right.name));
    Ok(contexts)
}

#[tauri::command]
async fn check_context_connection(context: String) -> Result<(), String> {
    let client = client_for_context(&context).await?;
    client
        .apiserver_version()
        .await
        .map(|_| ())
        .map_err(kube_error)
}

#[tauri::command]
async fn list_namespaces(context: String) -> Result<Vec<NamespaceSummary>, String> {
    let client = client_for_context(&context).await?;
    let api: Api<Namespace> = Api::all(client);
    let list = api.list(&ListParams::default()).await.map_err(kube_error)?;

    let mut namespaces = list
        .items
        .into_iter()
        .map(|namespace| NamespaceSummary {
            name: namespace.name_any(),
            status: namespace
                .status
                .and_then(|status| status.phase)
                .unwrap_or_else(|| "Unknown".to_string()),
        })
        .collect::<Vec<_>>();

    namespaces.sort_by(|left, right| left.name.cmp(&right.name));
    Ok(namespaces)
}

#[tauri::command]
async fn list_resources(
    context: String,
    namespace: String,
    view: ResourceView,
) -> Result<Vec<ResourceSummary>, String> {
    let client = client_for_context(&context).await?;
    let mut resources = Vec::new();
    let all_namespaces = namespace.is_empty();

    append_typed(
        &mut resources,
        if all_namespaces {
            Api::<Deployment>::all(client.clone())
        } else {
            Api::<Deployment>::namespaced(client.clone(), &namespace)
        },
        "Deployment",
        deployment_summary,
    )
    .await?;
    append_typed(
        &mut resources,
        if all_namespaces {
            Api::<StatefulSet>::all(client.clone())
        } else {
            Api::<StatefulSet>::namespaced(client.clone(), &namespace)
        },
        "StatefulSet",
        stateful_set_summary,
    )
    .await?;
    append_typed(
        &mut resources,
        if all_namespaces {
            Api::<DaemonSet>::all(client.clone())
        } else {
            Api::<DaemonSet>::namespaced(client.clone(), &namespace)
        },
        "DaemonSet",
        daemon_set_summary,
    )
    .await?;
    append_typed(
        &mut resources,
        if all_namespaces {
            Api::<Job>::all(client.clone())
        } else {
            Api::<Job>::namespaced(client.clone(), &namespace)
        },
        "Job",
        job_summary,
    )
    .await?;
    append_typed(
        &mut resources,
        if all_namespaces {
            Api::<CronJob>::all(client.clone())
        } else {
            Api::<CronJob>::namespaced(client.clone(), &namespace)
        },
        "CronJob",
        cron_job_summary,
    )
    .await?;

    if matches!(view, ResourceView::All) {
        append_typed(
            &mut resources,
            if all_namespaces {
                Api::<Pod>::all(client.clone())
            } else {
                Api::<Pod>::namespaced(client.clone(), &namespace)
            },
            "Pod",
            pod_summary,
        )
        .await?;
        append_typed(
            &mut resources,
            if all_namespaces {
                Api::<Service>::all(client.clone())
            } else {
                Api::<Service>::namespaced(client.clone(), &namespace)
            },
            "Service",
            simple_active_summary,
        )
        .await?;
        append_typed(
            &mut resources,
            if all_namespaces {
                Api::<Ingress>::all(client.clone())
            } else {
                Api::<Ingress>::namespaced(client.clone(), &namespace)
            },
            "Ingress",
            simple_active_summary,
        )
        .await?;
        append_typed(
            &mut resources,
            if all_namespaces {
                Api::<ConfigMap>::all(client.clone())
            } else {
                Api::<ConfigMap>::namespaced(client.clone(), &namespace)
            },
            "ConfigMap",
            simple_active_summary,
        )
        .await?;
        append_typed(
            &mut resources,
            if all_namespaces {
                Api::<Secret>::all(client.clone())
            } else {
                Api::<Secret>::namespaced(client.clone(), &namespace)
            },
            "Secret",
            simple_active_summary,
        )
        .await?;
        append_typed(
            &mut resources,
            if all_namespaces {
                Api::<PersistentVolumeClaim>::all(client)
            } else {
                Api::<PersistentVolumeClaim>::namespaced(client, &namespace)
            },
            "PersistentVolumeClaim",
            pvc_summary,
        )
        .await?;
    }

    resources.sort_by(|left, right| {
        left.kind
            .cmp(&right.kind)
            .then_with(|| left.namespace.cmp(&right.namespace))
            .then_with(|| left.name.cmp(&right.name))
    });

    Ok(resources)
}

#[tauri::command]
async fn list_nodes(context: String) -> Result<Vec<ResourceSummary>, String> {
    let client = client_for_context(&context).await?;
    let api: Api<Node> = Api::all(client);
    let list = api.list(&ListParams::default()).await.map_err(kube_error)?;

    let mut nodes = list.items.into_iter().map(node_summary).collect::<Vec<_>>();
    nodes.sort_by(|l, r| l.name.cmp(&r.name));
    Ok(nodes)
}

#[tauri::command]
async fn list_node_pod_stats(context: String) -> Result<Vec<NodePodStats>, String> {
    let client = client_for_context(&context).await?;

    let nodes_api: Api<Node> = Api::all(client.clone());
    let nodes = nodes_api
        .list(&ListParams::default())
        .await
        .map_err(kube_error)?;

    let pods_api: Api<Pod> = Api::all(client);
    let pods = pods_api
        .list(&ListParams::default())
        .await
        .map_err(kube_error)?;

    let mut pod_counts: HashMap<String, i32> = HashMap::new();
    for pod in &pods.items {
        if let Some(node_name) = pod.spec.as_ref().and_then(|spec| spec.node_name.clone()) {
            *pod_counts.entry(node_name).or_insert(0) += 1;
        }
    }

    let mut stats = nodes
        .items
        .into_iter()
        .filter_map(|node| {
            let node_name = node.name_any();
            let allocatable_pods = node
                .status
                .as_ref()
                .and_then(|status| status.allocatable.as_ref())
                .and_then(|allocatable| allocatable.get("pods"))
                .and_then(|quantity| quantity.0.parse::<i32>().ok());
            let capacity_pods = node
                .status
                .as_ref()
                .and_then(|status| status.capacity.as_ref())
                .and_then(|capacity| capacity.get("pods"))
                .and_then(|quantity| quantity.0.parse::<i32>().ok());
            let pod_count = pod_counts.get(&node_name).copied().unwrap_or(0);

            Some(NodePodStats {
                node_name,
                pod_count,
                allocatable_pods,
                capacity_pods,
            })
        })
        .collect::<Vec<_>>();

    stats.sort_by(|left, right| left.node_name.cmp(&right.node_name));
    Ok(stats)
}

#[tauri::command]
async fn get_node_workloads(context: String, node_name: String) -> Result<NodeWorkloads, String> {
    let client = client_for_context(&context).await?;

    // All pods scheduled on this node
    let pod_api: Api<Pod> = Api::all(client.clone());
    let pod_list = pod_api
        .list(&ListParams::default().fields(&format!("spec.nodeName={}", node_name)))
        .await
        .map_err(kube_error)?;

    // All ReplicaSets to resolve their Deployment owners
    let rs_api: Api<ReplicaSet> = Api::all(client.clone());
    let all_rs = rs_api
        .list(&ListParams::default())
        .await
        .map_err(kube_error)?;
    let rs_map: HashMap<(String, String), ReplicaSet> = all_rs
        .items
        .into_iter()
        .map(|rs| ((rs.namespace().unwrap_or_default(), rs.name_any()), rs))
        .collect();

    let mut standalone_pods: Vec<ResourceSummary> = Vec::new();
    let mut deployment_refs: HashSet<(String, String)> = HashSet::new();
    let mut sts_refs: HashSet<(String, String)> = HashSet::new();
    let mut ds_refs: HashSet<(String, String)> = HashSet::new();
    let mut job_refs: HashSet<(String, String)> = HashSet::new();
    let mut rs_refs: HashSet<(String, String)> = HashSet::new();

    for pod in &pod_list.items {
        let ns = pod.namespace().unwrap_or_default();
        let owners = pod.owner_references();

        if owners.is_empty() {
            standalone_pods.push(pod_summary(pod.clone(), "Pod"));
            continue;
        }

        let mut found_controller = false;

        for owner in owners {
            match owner.kind.as_str() {
                "ReplicaSet" => {
                    found_controller = true;
                    let rs_key = (ns.clone(), owner.name.clone());
                    if let Some(rs) = rs_map.get(&rs_key) {
                        if let Some(dep_owner) = rs
                            .owner_references()
                            .iter()
                            .find(|o| o.kind == "Deployment")
                        {
                            deployment_refs.insert((ns.clone(), dep_owner.name.clone()));
                        } else {
                            rs_refs.insert(rs_key);
                        }
                    } else {
                        rs_refs.insert(rs_key);
                    }
                }
                "StatefulSet" => {
                    found_controller = true;
                    sts_refs.insert((ns.clone(), owner.name.clone()));
                }
                "DaemonSet" => {
                    found_controller = true;
                    ds_refs.insert((ns.clone(), owner.name.clone()));
                }
                "Job" => {
                    found_controller = true;
                    job_refs.insert((ns.clone(), owner.name.clone()));
                }
                _ => {}
            }
        }

        if !found_controller {
            standalone_pods.push(pod_summary(pod.clone(), "Pod"));
        }
    }

    let mut deployments = Vec::new();
    for (ns, name) in &deployment_refs {
        let api: Api<Deployment> = Api::namespaced(client.clone(), ns);
        if let Ok(dep) = api.get(name).await {
            deployments.push(deployment_summary(dep, "Deployment"));
        }
    }
    deployments.sort_by(|l, r| l.namespace.cmp(&r.namespace).then(l.name.cmp(&r.name)));

    let mut stateful_sets = Vec::new();
    for (ns, name) in &sts_refs {
        let api: Api<StatefulSet> = Api::namespaced(client.clone(), ns);
        if let Ok(sts) = api.get(name).await {
            stateful_sets.push(stateful_set_summary(sts, "StatefulSet"));
        }
    }
    stateful_sets.sort_by(|l, r| l.namespace.cmp(&r.namespace).then(l.name.cmp(&r.name)));

    let mut daemon_sets = Vec::new();
    for (ns, name) in &ds_refs {
        let api: Api<DaemonSet> = Api::namespaced(client.clone(), ns);
        if let Ok(ds) = api.get(name).await {
            daemon_sets.push(daemon_set_summary(ds, "DaemonSet"));
        }
    }
    daemon_sets.sort_by(|l, r| l.namespace.cmp(&r.namespace).then(l.name.cmp(&r.name)));

    let mut jobs = Vec::new();
    for (ns, name) in &job_refs {
        let api: Api<Job> = Api::namespaced(client.clone(), ns);
        if let Ok(job) = api.get(name).await {
            jobs.push(job_summary(job, "Job"));
        }
    }
    jobs.sort_by(|l, r| l.namespace.cmp(&r.namespace).then(l.name.cmp(&r.name)));

    let mut replica_sets = Vec::new();
    for (ns, name) in &rs_refs {
        let api: Api<ReplicaSet> = Api::namespaced(client.clone(), ns);
        if let Ok(rs) = api.get(name).await {
            replica_sets.push(replica_set_summary(rs, "ReplicaSet"));
        }
    }
    replica_sets.sort_by(|l, r| l.namespace.cmp(&r.namespace).then(l.name.cmp(&r.name)));

    standalone_pods.sort_by(|l, r| l.namespace.cmp(&r.namespace).then(l.name.cmp(&r.name)));

    let mut all_pods = pod_list
        .items
        .into_iter()
        .map(|pod| pod_summary(pod, "Pod"))
        .collect::<Vec<_>>();
    all_pods.sort_by(|l, r| l.namespace.cmp(&r.namespace).then(l.name.cmp(&r.name)));

    Ok(NodeWorkloads {
        deployments,
        stateful_sets,
        daemon_sets,
        jobs,
        replica_sets,
        pods: standalone_pods,
        all_pods,
    })
}

#[tauri::command]
async fn list_crds(context: String) -> Result<Vec<CrdGroup>, String> {
    let client = client_for_context(&context).await?;
    let api: Api<CustomResourceDefinition> = Api::all(client);
    let list = api.list(&ListParams::default()).await.map_err(kube_error)?;
    let mut groups: BTreeMap<String, Vec<CrdResource>> = BTreeMap::new();

    for crd in list.items {
        let Some(version) = crd
            .spec
            .versions
            .iter()
            .find(|version| version.served && version.storage)
            .or_else(|| crd.spec.versions.iter().find(|version| version.served))
        else {
            continue;
        };

        groups
            .entry(crd.spec.group.clone())
            .or_default()
            .push(CrdResource {
                group: crd.spec.group.clone(),
                version: version.name.clone(),
                kind: crd.spec.names.kind.clone(),
                plural: crd.spec.names.plural.clone(),
                scope: crd.spec.scope.clone(),
                printer_columns: version
                    .additional_printer_columns
                    .clone()
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|column| column.priority.unwrap_or(0) == 0)
                    .map(|column| PrinterColumn {
                        name: column.name,
                        json_path: column.json_path,
                        priority: column.priority,
                    })
                    .collect(),
            });
    }

    Ok(groups
        .into_iter()
        .map(|(group, mut resources)| {
            resources.sort_by(|left, right| left.kind.cmp(&right.kind));
            CrdGroup { group, resources }
        })
        .collect())
}

#[tauri::command]
async fn list_custom_resources(
    context: String,
    namespace: String,
    resource: CrdResource,
) -> Result<CustomResourceTable, String> {
    let client = client_for_context(&context).await?;
    let api_resource = ApiResource {
        group: resource.group.clone(),
        version: resource.version.clone(),
        api_version: format!("{}/{}", resource.group, resource.version),
        kind: resource.kind.clone(),
        plural: resource.plural.clone(),
    };
    let filter_ns = resource.scope == "Namespaced" && !namespace.is_empty();
    let api: Api<DynamicObject> = if filter_ns {
        Api::namespaced_with(client, &namespace, &api_resource)
    } else {
        Api::all_with(client, &api_resource)
    };
    let list = api.list(&ListParams::default()).await.map_err(kube_error)?;
    let show_namespace = !filter_ns;
    let mut rows = list
        .items
        .into_iter()
        .map(|object| custom_resource_row(&resource, object, show_namespace))
        .collect::<Vec<_>>();
    let columns = custom_resource_columns(&resource, show_namespace);

    rows.sort_by(|left, right| {
        left.first()
            .cmp(&right.first())
            .then_with(|| left.get(1).cmp(&right.get(1)))
    });

    Ok(CustomResourceTable {
        title: resource.kind,
        count: rows.len(),
        columns,
        rows,
    })
}

#[tauri::command]
async fn get_custom_resource_details(
    context: String,
    resource: CrdResource,
    namespace: String,
    name: String,
) -> Result<WorkloadDetails, String> {
    let client = client_for_context(&context).await?;
    let api_resource = ApiResource {
        group: resource.group.clone(),
        version: resource.version.clone(),
        api_version: format!("{}/{}", resource.group, resource.version),
        kind: resource.kind.clone(),
        plural: resource.plural.clone(),
    };
    let api: Api<DynamicObject> = if resource.scope == "Namespaced" && !namespace.is_empty() {
        Api::namespaced_with(client, &namespace, &api_resource)
    } else {
        Api::all_with(client, &api_resource)
    };
    let object = api.get(&name).await.map_err(kube_error)?;
    let labels = object.meta().labels.clone().unwrap_or_default();
    let annotations = object.meta().annotations.clone().unwrap_or_default();

    Ok(WorkloadDetails {
        name: object.name_any(),
        kind: resource.kind.clone(),
        namespace,
        age: age_for(&object),
        ready: None,
        status: "Active".to_string(),
        images: Vec::new(),
        resource_totals: ResourceTotals::default(),
        labels: key_values(labels),
        annotations: key_values(annotations),
        pods: Vec::new(),
        jobs: Vec::new(),
        services: Vec::new(),
        pvcs: Vec::new(),
        config_warnings: Vec::new(),
        service_type: None,
        cluster_ip: None,
        external_ips: Vec::new(),
        internal_traffic_policy: None,
        ip_families: Vec::new(),
        service_selector: Vec::new(),
        service_ports: Vec::new(),
        pvc_capacity: None,
        pvc_storage_class: None,
        pvc_access_modes: Vec::new(),
        pvc_volume_name: None,
        has_previous_logs: false,
        default_service_account: false,
        host_network: false,
        host_pid: false,
        host_ipc: false,
        spread_verdict: None,
        containers: Vec::new(),
    })
}

#[tauri::command]
async fn get_custom_resource_yaml(
    context: String,
    resource: CrdResource,
    namespace: String,
    name: String,
) -> Result<String, String> {
    let client = client_for_context(&context).await?;
    let api_resource = ApiResource {
        group: resource.group.clone(),
        version: resource.version.clone(),
        api_version: format!("{}/{}", resource.group, resource.version),
        kind: resource.kind.clone(),
        plural: resource.plural.clone(),
    };
    let api: Api<DynamicObject> = if resource.scope == "Namespaced" && !namespace.is_empty() {
        Api::namespaced_with(client, &namespace, &api_resource)
    } else {
        Api::all_with(client, &api_resource)
    };
    let object = api.get(&name).await.map_err(kube_error)?;
    serde_yaml::to_string(&object).map_err(|error| error.to_string())
}

#[tauri::command]
async fn get_workload_details(
    context: String,
    namespace: String,
    kind: String,
    name: String,
) -> Result<WorkloadDetails, String> {
    let client = client_for_context(&context).await?;

    match kind.as_str() {
        "Deployment" => {
            let api: Api<Deployment> = Api::namespaced(client.clone(), &namespace);
            let deployment = api.get(&name).await.map_err(kube_error)?;
            workload_details_from_deployment(client, namespace, deployment).await
        }
        "StatefulSet" => {
            let api: Api<StatefulSet> = Api::namespaced(client.clone(), &namespace);
            let stateful_set = api.get(&name).await.map_err(kube_error)?;
            workload_details_from_stateful_set(client, namespace, stateful_set).await
        }
        "DaemonSet" => {
            let api: Api<DaemonSet> = Api::namespaced(client.clone(), &namespace);
            let daemon_set = api.get(&name).await.map_err(kube_error)?;
            workload_details_from_daemon_set(client, namespace, daemon_set).await
        }
        "Job" => {
            let api: Api<Job> = Api::namespaced(client, &namespace);
            let job = api.get(&name).await.map_err(kube_error)?;
            let status = job_summary(job.clone(), "Job").status;
            let images = job
                .spec
                .as_ref()
                .and_then(|spec| spec.template.spec.as_ref())
                .map(container_images)
                .unwrap_or_default();
            let mut details = generic_details(job, "Job", namespace, &status, None);
            details.images = images;
            Ok(details)
        }
        "CronJob" => {
            let api: Api<CronJob> = Api::namespaced(client.clone(), &namespace);
            let cron_job = api.get(&name).await.map_err(kube_error)?;
            let jobs = jobs_for_cron_job(client, &namespace, &name).await?;
            let images = cron_job
                .spec
                .as_ref()
                .and_then(|spec| spec.job_template.spec.as_ref())
                .and_then(|spec| spec.template.spec.as_ref())
                .map(container_images)
                .unwrap_or_default();
            let mut details = generic_details(cron_job, "CronJob", namespace, "Active", None);
            details.jobs = jobs;
            details.images = images;
            Ok(details)
        }
        "Pod" => {
            let api: Api<Pod> = Api::namespaced(client.clone(), &namespace);
            let pod = api.get(&name).await.map_err(kube_error)?;
            let status = pod_summary(pod.clone(), "Pod").status;
            let pod_spec = pod.spec.as_ref();
            let pvcs = pvcs_for(client, &namespace, pod_spec).await?;
            let mut details = pod_details(pod, namespace, &status);
            details.pvcs = pvcs;
            Ok(details)
        }
        "Service" => {
            let api: Api<Service> = Api::namespaced(client, &namespace);
            let service = api.get(&name).await.map_err(kube_error)?;
            Ok(service_details(service, namespace))
        }
        "Ingress" => {
            let api: Api<Ingress> = Api::namespaced(client, &namespace);
            let ingress = api.get(&name).await.map_err(kube_error)?;
            Ok(generic_details(
                ingress, "Ingress", namespace, "Active", None,
            ))
        }
        "ConfigMap" => {
            let api: Api<ConfigMap> = Api::namespaced(client, &namespace);
            let config_map = api.get(&name).await.map_err(kube_error)?;
            Ok(generic_details(
                config_map,
                "ConfigMap",
                namespace,
                "Active",
                None,
            ))
        }
        "Secret" => {
            let api: Api<Secret> = Api::namespaced(client, &namespace);
            let secret = api.get(&name).await.map_err(kube_error)?;
            Ok(generic_details(secret, "Secret", namespace, "Active", None))
        }
        "PersistentVolumeClaim" => {
            let api: Api<PersistentVolumeClaim> = Api::namespaced(client, &namespace);
            let pvc = api.get(&name).await.map_err(kube_error)?;
            Ok(pvc_details(pvc, namespace))
        }
        _ => Err(format!(
            "Details are not available for kind `{}` yet.",
            kind
        )),
    }
}

#[tauri::command]
async fn start_workload_log_stream(
    app: AppHandle,
    streams: State<'_, LogStreams>,
    context: String,
    namespace: String,
    kind: String,
    name: String,
    stream_id: String,
    previous: bool,
) -> Result<(), String> {
    abort_log_stream(&streams, &stream_id);

    let client = client_for_context(&context).await?;
    let pods_api: Api<Pod> = Api::namespaced(client.clone(), &namespace);
    let pods = if kind == "Pod" {
        vec![pods_api.get(&name).await.map_err(kube_error)?]
    } else {
        let selector = workload_selector(client.clone(), &namespace, &kind, &name).await?;
        pods_api
            .list(&ListParams::default().labels(&label_selector(&selector)))
            .await
            .map(|list| list.items)
            .map_err(kube_error)?
    };
    let mut handles = Vec::new();

    for pod in pods {
        let pod_name = pod.name_any();
        let container_names = pod
            .spec
            .as_ref()
            .map(|spec| {
                spec.containers
                    .iter()
                    .map(|container| container.name.clone())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();

        for container_name in container_names {
            let pod_api = pods_api.clone();
            let app_handle = app.clone();
            let stream_id = stream_id.clone();
            let pod_name = pod_name.clone();
            let handle = tauri::async_runtime::spawn(async move {
                let params = LogParams {
                    container: Some(container_name.clone()),
                    follow: !previous,
                    tail_lines: if previous { None } else { Some(200) },
                    timestamps: true,
                    previous,
                    ..LogParams::default()
                };

                match pod_api.log_stream(&pod_name, &params).await {
                    Ok(reader) => {
                        let mut lines = reader.lines();

                        while let Some(next_line) = lines.next().await {
                            match next_line {
                                Ok(line) => {
                                    let _ = app_handle.emit(
                                        "workload-log",
                                        LogLine {
                                            stream_id: stream_id.clone(),
                                            pod: pod_name.clone(),
                                            container: container_name.clone(),
                                            line,
                                        },
                                    );
                                }
                                Err(error) => {
                                    let _ = app_handle.emit(
                                        "workload-log",
                                        LogLine {
                                            stream_id: stream_id.clone(),
                                            pod: pod_name.clone(),
                                            container: container_name.clone(),
                                            line: format!("log stream error: {}", error),
                                        },
                                    );
                                    break;
                                }
                            }
                        }
                    }
                    Err(error) => {
                        let error_str = error.to_string();
                        let line =
                            if previous && error_str.contains("previous terminated container") {
                                format!(
                                    "No previous container logs available for \"{}\"",
                                    container_name
                                )
                            } else {
                                format!("unable to open log stream: {}", error)
                            };
                        let _ = app_handle.emit(
                            "workload-log",
                            LogLine {
                                stream_id,
                                pod: pod_name,
                                container: container_name,
                                line,
                            },
                        );
                    }
                }
            });
            handles.push(handle);
        }
    }

    streams
        .0
        .lock()
        .map_err(|_| "Unable to lock log stream registry.".to_string())?
        .insert(stream_id, handles);

    Ok(())
}

#[tauri::command]
async fn create_job_from_cronjob(
    context: String,
    namespace: String,
    cron_job_name: String,
    job_name: String,
) -> Result<String, String> {
    use k8s_openapi::apimachinery::pkg::apis::meta::v1::OwnerReference;

    let job_name = job_name.trim().to_string();
    if job_name.is_empty() {
        return Err("Job name is required".to_string());
    }
    let client = client_for_context(&context).await?;
    let cron_api: Api<CronJob> = Api::namespaced(client.clone(), &namespace);
    let cron_job = cron_api.get(&cron_job_name).await.map_err(kube_error)?;
    let template = cron_job
        .spec
        .as_ref()
        .map(|spec| spec.job_template.clone())
        .ok_or_else(|| "CronJob has no spec".to_string())?;

    let mut annotations = template
        .metadata
        .as_ref()
        .and_then(|m| m.annotations.clone())
        .unwrap_or_default();
    annotations.insert(
        "cronjob.kubernetes.io/instantiate".to_string(),
        "manual".to_string(),
    );

    let mut job = Job::default();
    job.metadata.name = Some(job_name);
    job.metadata.namespace = Some(namespace.clone());
    job.metadata.labels = template.metadata.as_ref().and_then(|m| m.labels.clone());
    job.metadata.annotations = Some(annotations);
    job.metadata.owner_references = Some(vec![OwnerReference {
        api_version: "batch/v1".to_string(),
        kind: "CronJob".to_string(),
        name: cron_job.name_any(),
        uid: cron_job.metadata.uid.clone().unwrap_or_default(),
        controller: Some(true),
        block_owner_deletion: Some(true),
    }]);
    job.spec = template.spec;

    let jobs: Api<Job> = Api::namespaced(client, &namespace);
    let created = jobs
        .create(&Default::default(), &job)
        .await
        .map_err(kube_error)?;
    Ok(created.name_any())
}

#[tauri::command]
fn stop_log_stream(streams: State<'_, LogStreams>, stream_id: String) -> Result<(), String> {
    abort_log_stream(&streams, &stream_id);
    Ok(())
}

#[tauri::command]
async fn list_workload_events(
    context: String,
    namespace: String,
    kind: String,
    name: String,
) -> Result<Vec<EventSummary>, String> {
    let client = client_for_context(&context).await?;
    let event_api: Api<CoreEvent> = Api::namespaced(client.clone(), &namespace);

    let selector = format!("involvedObject.kind={},involvedObject.name={}", kind, name);
    let list = event_api
        .list(&ListParams::default().fields(&selector))
        .await
        .map_err(kube_error)?;
    let mut events: Vec<EventSummary> = list.items.into_iter().map(event_summary).collect();

    // For Deployments, also collect events from owned ReplicaSets and their Pods
    if kind == "Deployment" {
        let rs_api: Api<ReplicaSet> = Api::namespaced(client.clone(), &namespace);
        let all_rs = rs_api
            .list(&ListParams::default())
            .await
            .map_err(kube_error)?;
        let owned_rs: Vec<String> = all_rs
            .items
            .iter()
            .filter(|rs| {
                rs.owner_references()
                    .iter()
                    .any(|o| o.kind == "Deployment" && o.name == name)
            })
            .map(|rs| rs.name_any())
            .collect();

        for rs_name in &owned_rs {
            let rs_selector = format!(
                "involvedObject.kind=ReplicaSet,involvedObject.name={}",
                rs_name
            );
            if let Ok(rs_list) = event_api
                .list(&ListParams::default().fields(&rs_selector))
                .await
            {
                events.extend(rs_list.items.into_iter().map(event_summary));
            }
        }

        // Pods owned by any of those ReplicaSets
        let pod_api: Api<Pod> = Api::namespaced(client.clone(), &namespace);
        let all_pods = pod_api
            .list(&ListParams::default())
            .await
            .map_err(kube_error)?;
        let owned_pods: Vec<String> = all_pods
            .items
            .iter()
            .filter(|pod| {
                pod.owner_references()
                    .iter()
                    .any(|o| o.kind == "ReplicaSet" && owned_rs.contains(&o.name))
            })
            .map(|pod| pod.name_any())
            .collect();

        for pod_name in owned_pods {
            let pod_selector = format!("involvedObject.kind=Pod,involvedObject.name={}", pod_name);
            if let Ok(pod_list) = event_api
                .list(&ListParams::default().fields(&pod_selector))
                .await
            {
                events.extend(pod_list.items.into_iter().map(event_summary));
            }
        }
    }

    // For StatefulSets and DaemonSets, collect events from owned Pods
    if kind == "StatefulSet" || kind == "DaemonSet" {
        let pod_api: Api<Pod> = Api::namespaced(client.clone(), &namespace);
        let all_pods = pod_api
            .list(&ListParams::default())
            .await
            .map_err(kube_error)?;
        let owned_pods: Vec<String> = all_pods
            .items
            .iter()
            .filter(|pod| {
                pod.owner_references()
                    .iter()
                    .any(|o| o.kind == kind && o.name == name)
            })
            .map(|pod| pod.name_any())
            .collect();

        for pod_name in owned_pods {
            let pod_selector = format!("involvedObject.kind=Pod,involvedObject.name={}", pod_name);
            if let Ok(pod_list) = event_api
                .list(&ListParams::default().fields(&pod_selector))
                .await
            {
                events.extend(pod_list.items.into_iter().map(event_summary));
            }
        }
    }

    events.sort_by(|left, right| right.last_seen.cmp(&left.last_seen));
    events.dedup_by_key(|e| (e.reason.clone(), e.message.clone(), e.last_seen.clone()));
    Ok(events)
}

#[tauri::command]
async fn get_workload_yaml(
    context: String,
    namespace: String,
    kind: String,
    name: String,
) -> Result<String, String> {
    let client = client_for_context(&context).await?;

    match kind.as_str() {
        "Deployment" => {
            let api: Api<Deployment> = Api::namespaced(client, &namespace);
            let deployment = api.get(&name).await.map_err(kube_error)?;
            serde_yaml::to_string(&deployment).map_err(|error| error.to_string())
        }
        "StatefulSet" => {
            let api: Api<StatefulSet> = Api::namespaced(client, &namespace);
            let stateful_set = api.get(&name).await.map_err(kube_error)?;
            serde_yaml::to_string(&stateful_set).map_err(|error| error.to_string())
        }
        "DaemonSet" => {
            let api: Api<DaemonSet> = Api::namespaced(client, &namespace);
            let daemon_set = api.get(&name).await.map_err(kube_error)?;
            serde_yaml::to_string(&daemon_set).map_err(|error| error.to_string())
        }
        "Job" => {
            let api: Api<Job> = Api::namespaced(client, &namespace);
            let job = api.get(&name).await.map_err(kube_error)?;
            serde_yaml::to_string(&job).map_err(|error| error.to_string())
        }
        "CronJob" => {
            let api: Api<CronJob> = Api::namespaced(client, &namespace);
            let cron_job = api.get(&name).await.map_err(kube_error)?;
            serde_yaml::to_string(&cron_job).map_err(|error| error.to_string())
        }
        "Pod" => {
            let api: Api<Pod> = Api::namespaced(client, &namespace);
            let pod = api.get(&name).await.map_err(kube_error)?;
            serde_yaml::to_string(&pod).map_err(|error| error.to_string())
        }
        "Service" => {
            let api: Api<Service> = Api::namespaced(client, &namespace);
            let service = api.get(&name).await.map_err(kube_error)?;
            serde_yaml::to_string(&service).map_err(|error| error.to_string())
        }
        "Ingress" => {
            let api: Api<Ingress> = Api::namespaced(client, &namespace);
            let ingress = api.get(&name).await.map_err(kube_error)?;
            serde_yaml::to_string(&ingress).map_err(|error| error.to_string())
        }
        "ConfigMap" => {
            let api: Api<ConfigMap> = Api::namespaced(client, &namespace);
            let config_map = api.get(&name).await.map_err(kube_error)?;
            serde_yaml::to_string(&config_map).map_err(|error| error.to_string())
        }
        "Secret" => {
            let api: Api<Secret> = Api::namespaced(client, &namespace);
            let secret = api.get(&name).await.map_err(kube_error)?;
            serde_yaml::to_string(&secret).map_err(|error| error.to_string())
        }
        "PersistentVolumeClaim" => {
            let api: Api<PersistentVolumeClaim> = Api::namespaced(client, &namespace);
            let pvc = api.get(&name).await.map_err(kube_error)?;
            serde_yaml::to_string(&pvc).map_err(|error| error.to_string())
        }
        "Node" => {
            let api: Api<Node> = Api::all(client);
            let node = api.get(&name).await.map_err(kube_error)?;
            serde_yaml::to_string(&node).map_err(|error| error.to_string())
        }
        "ReplicaSet" => {
            let api: Api<ReplicaSet> = Api::namespaced(client, &namespace);
            let rs = api.get(&name).await.map_err(kube_error)?;
            serde_yaml::to_string(&rs).map_err(|error| error.to_string())
        }
        _ => Err(format!("YAML is not available for kind `{}` yet.", kind)),
    }
}

async fn client_for_context(context: &str) -> Result<Client, String> {
    hydrate_login_shell_environment();
    let options = KubeConfigOptions {
        context: Some(context.to_string()),
        ..KubeConfigOptions::default()
    };
    let config = Config::from_kubeconfig(&options)
        .await
        .map_err(|error| format!("Unable to load kube context `{}`: {}", context, error))?;

    Client::try_from(config)
        .map_err(|error| format!("Unable to create Kubernetes API client: {}", error))
}

fn hydrate_login_shell_environment() {
    static IMPORTED: OnceLock<()> = OnceLock::new();

    IMPORTED.get_or_init(|| {
        let shell = env::var("SHELL").unwrap_or_else(|_| "/bin/zsh".to_string());
        let shell = if shell.trim().is_empty() {
            "/bin/zsh".to_string()
        } else {
            shell
        };

        // Import the whole shell environment, not just a few variables:
        // exec credential plugins (e.g. gke-gcloud-auth-plugin, aws, az) rely on
        // things like CLOUDSDK_*, AWS_*, GOOGLE_APPLICATION_CREDENTIALS and
        // python paths, which a GUI-launched app does not inherit.
        //
        // Prefer an interactive login shell (`-ilc`): many installers (including
        // the Google Cloud SDK) add their PATH entries to ~/.zshrc / ~/.bashrc,
        // which a plain login shell (`-lc`) does not read. Fall back to `-lc`
        // if the interactive shell fails or hangs.
        let entries = read_shell_environment(&shell, "-ilc")
            .or_else(|| read_shell_environment(&shell, "-lc"));

        if let Some(entries) = entries {
            const SKIP: [&str; 6] = [
                "PWD",
                "OLDPWD",
                "SHLVL",
                "_",
                "TERM_SESSION_ID",
                "SHELL_SESSIONS_DISABLE",
            ];

            for (key, value) in entries {
                if key.is_empty() || SKIP.contains(&key.as_str()) || key.starts_with("XPC_") {
                    continue;
                }
                set_env_if_present(&key, Some(&value));
            }
        }

        append_known_tool_paths();
    });
}

/// Runs `$SHELL <flags> 'env -0'` and returns the variables it prints.
/// Output is preceded by a marker so anything the shell's rc files print
/// to stdout is ignored. Gives up after a few seconds.
fn read_shell_environment(shell: &str, flags: &str) -> Option<Vec<(String, String)>> {
    use std::{
        io::Read,
        process::Stdio,
        thread,
        time::{Duration, Instant},
    };

    const MARKER: &str = "__KARTO_ENV_START__";
    const TIMEOUT: Duration = Duration::from_secs(10);

    let script = format!("printf '\\0{MARKER}\\0'; command env -0");
    let mut child = Command::new(shell)
        .args([flags, script.as_str()])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;

    // Read stdout on another thread so a chatty rc file can't fill the pipe
    // and block the shell while we wait on it.
    let mut stdout = child.stdout.take()?;
    let reader = thread::spawn(move || {
        let mut buffer = Vec::new();
        let _ = stdout.read_to_end(&mut buffer);
        buffer
    });

    let started = Instant::now();
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if started.elapsed() < TIMEOUT => thread::sleep(Duration::from_millis(25)),
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    };

    let output = reader.join().ok()?;
    if !status.success() {
        return None;
    }

    let mut parts = output.split(|byte| *byte == 0);
    parts.find(|part| *part == MARKER.as_bytes())?;

    let entries: Vec<(String, String)> = parts
        .filter_map(|entry| {
            let entry = String::from_utf8_lossy(entry);
            let (key, value) = entry.split_once('=')?;
            Some((key.to_string(), value.to_string()))
        })
        .collect();

    (!entries.is_empty()).then_some(entries)
}

/// Appends common install locations of exec credential plugins to PATH when
/// they exist and are not already present, in case the shell import missed them.
fn append_known_tool_paths() {
    let home = env::var_os("HOME").map(std::path::PathBuf::from);
    let mut candidates: Vec<std::path::PathBuf> = vec![
        "/opt/homebrew/share/google-cloud-sdk/bin".into(),
        "/usr/local/share/google-cloud-sdk/bin".into(),
        "/usr/lib/google-cloud-sdk/bin".into(),
        "/snap/bin".into(),
        "/opt/homebrew/bin".into(),
        "/usr/local/bin".into(),
    ];
    if let Some(home) = home {
        candidates.push(home.join("google-cloud-sdk/bin"));
    }

    let mut paths: Vec<std::path::PathBuf> = env::var_os("PATH")
        .map(|path| env::split_paths(&path).collect())
        .unwrap_or_default();

    let mut changed = false;
    for candidate in candidates {
        if candidate.is_dir() && !paths.contains(&candidate) {
            paths.push(candidate);
            changed = true;
        }
    }

    if changed {
        if let Ok(joined) = env::join_paths(paths) {
            env::set_var("PATH", joined);
        }
    }
}

fn set_env_if_present(key: &str, value: Option<&String>) {
    let Some(value) = value else {
        return;
    };

    if value.is_empty() {
        return;
    }

    env::set_var(key, value);
}

async fn append_typed<K, F>(
    resources: &mut Vec<ResourceSummary>,
    api: Api<K>,
    kind: &'static str,
    summarize: F,
) -> Result<(), String>
where
    K: Clone + std::fmt::Debug + kube::Resource<DynamicType = ()> + serde::de::DeserializeOwned,
    F: Fn(K, &'static str) -> ResourceSummary,
{
    let list = api.list(&ListParams::default()).await.map_err(kube_error)?;
    resources.extend(list.items.into_iter().map(|item| summarize(item, kind)));
    Ok(())
}

fn deployment_summary(item: Deployment, kind: &'static str) -> ResourceSummary {
    let ready = item
        .status
        .as_ref()
        .and_then(|status| status.ready_replicas)
        .unwrap_or(0);
    let desired = item
        .spec
        .as_ref()
        .and_then(|spec| spec.replicas)
        .unwrap_or(0);

    workload_summary(item, kind, ready, desired)
}

fn stateful_set_summary(item: StatefulSet, kind: &'static str) -> ResourceSummary {
    let ready = item
        .status
        .as_ref()
        .and_then(|status| status.ready_replicas)
        .unwrap_or(0);
    let desired = item
        .spec
        .as_ref()
        .and_then(|spec| spec.replicas)
        .unwrap_or(0);

    workload_summary(item, kind, ready, desired)
}

async fn workload_details_from_deployment(
    client: Client,
    namespace: String,
    deployment: Deployment,
) -> Result<WorkloadDetails, String> {
    let labels = deployment.meta().labels.clone().unwrap_or_default();
    let annotations = deployment.meta().annotations.clone().unwrap_or_default();
    let selector = deployment
        .spec
        .as_ref()
        .and_then(|spec| spec.selector.match_labels.clone())
        .unwrap_or_default();
    let template_labels = deployment
        .spec
        .as_ref()
        .and_then(|spec| spec.template.metadata.as_ref())
        .and_then(|metadata| metadata.labels.clone())
        .unwrap_or_default();
    let images = deployment
        .spec
        .as_ref()
        .and_then(|spec| spec.template.spec.as_ref())
        .map(container_images)
        .unwrap_or_default();
    let resource_totals = deployment
        .spec
        .as_ref()
        .and_then(|spec| spec.template.spec.as_ref())
        .map(resource_totals)
        .unwrap_or_default();
    let config_warnings = deployment
        .spec
        .as_ref()
        .and_then(|spec| spec.template.spec.as_ref())
        .map(config_warnings_for)
        .unwrap_or_default();
    let ready = deployment
        .status
        .as_ref()
        .and_then(|status| status.ready_replicas)
        .unwrap_or(0);
    let desired = deployment
        .spec
        .as_ref()
        .and_then(|spec| spec.replicas)
        .unwrap_or(0);
    let status = if ready == desired && desired > 0 {
        "Running"
    } else {
        "Progressing"
    };

    let pod_spec = deployment
        .spec
        .as_ref()
        .and_then(|spec| spec.template.spec.as_ref());
    let container_diagnostics = pod_spec.map(container_diagnostics_for).unwrap_or_default();
    let default_service_account = pod_spec.map(uses_default_service_account).unwrap_or(true);
    let (host_network, host_pid, host_ipc) = pod_spec
        .map(host_namespace_flags)
        .unwrap_or((false, false, false));
    let (pods, placements) = pods_for(client.clone(), &namespace, &selector).await?;
    let node_zone = node_zone_map(client.clone()).await?;
    let spread_verdict = classify_spread(&placements, &node_zone);
    let has_previous_logs = pods.iter().any(|p| p.has_previous_logs);
    Ok(WorkloadDetails {
        name: deployment.name_any(),
        kind: "Deployment".to_string(),
        namespace: namespace.clone(),
        age: age_for(&deployment),
        ready: Some(format!("{}/{}", ready, desired)),
        status: status.to_string(),
        images,
        resource_totals,
        labels: key_values(labels),
        annotations: key_values(annotations),
        pods,
        jobs: Vec::new(),
        services: services_for(client.clone(), &namespace, &template_labels).await?,
        pvcs: pvcs_for(client, &namespace, pod_spec).await?,
        config_warnings,
        service_type: None,
        cluster_ip: None,
        external_ips: Vec::new(),
        internal_traffic_policy: None,
        ip_families: Vec::new(),
        service_selector: Vec::new(),
        service_ports: Vec::new(),
        pvc_capacity: None,
        pvc_storage_class: None,
        pvc_access_modes: Vec::new(),
        pvc_volume_name: None,
        has_previous_logs,
        default_service_account,
        host_network,
        host_pid,
        host_ipc,
        spread_verdict,
        containers: container_diagnostics,
    })
}

async fn workload_details_from_stateful_set(
    client: Client,
    namespace: String,
    stateful_set: StatefulSet,
) -> Result<WorkloadDetails, String> {
    let labels = stateful_set.meta().labels.clone().unwrap_or_default();
    let annotations = stateful_set.meta().annotations.clone().unwrap_or_default();
    let selector = stateful_set
        .spec
        .as_ref()
        .and_then(|spec| spec.selector.match_labels.clone())
        .unwrap_or_default();
    let template_labels = stateful_set
        .spec
        .as_ref()
        .and_then(|spec| spec.template.metadata.as_ref())
        .and_then(|metadata| metadata.labels.clone())
        .unwrap_or_default();
    let images = stateful_set
        .spec
        .as_ref()
        .and_then(|spec| spec.template.spec.as_ref())
        .map(container_images)
        .unwrap_or_default();
    let resource_totals = stateful_set
        .spec
        .as_ref()
        .and_then(|spec| spec.template.spec.as_ref())
        .map(resource_totals)
        .unwrap_or_default();
    let config_warnings = stateful_set
        .spec
        .as_ref()
        .and_then(|spec| spec.template.spec.as_ref())
        .map(config_warnings_for)
        .unwrap_or_default();
    let ready = stateful_set
        .status
        .as_ref()
        .and_then(|status| status.ready_replicas)
        .unwrap_or(0);
    let desired = stateful_set
        .spec
        .as_ref()
        .and_then(|spec| spec.replicas)
        .unwrap_or(0);
    let status = if ready == desired && desired > 0 {
        "Running"
    } else {
        "Progressing"
    };

    let pod_spec = stateful_set
        .spec
        .as_ref()
        .and_then(|spec| spec.template.spec.as_ref());
    let container_diagnostics = pod_spec.map(container_diagnostics_for).unwrap_or_default();
    let default_service_account = pod_spec.map(uses_default_service_account).unwrap_or(true);
    let (host_network, host_pid, host_ipc) = pod_spec
        .map(host_namespace_flags)
        .unwrap_or((false, false, false));
    let claim_templates: Vec<PersistentVolumeClaim> = stateful_set
        .spec
        .as_ref()
        .and_then(|spec| spec.volume_claim_templates.clone())
        .unwrap_or_default();
    let ss_name = stateful_set.name_any();
    let (pods, placements) = pods_for(client.clone(), &namespace, &selector).await?;
    let node_zone = node_zone_map(client.clone()).await?;
    let spread_verdict = classify_spread(&placements, &node_zone);
    let pod_names: Vec<String> = pods.iter().map(|p| p.name.clone()).collect();
    let has_previous_logs = pods.iter().any(|p| p.has_previous_logs);
    Ok(WorkloadDetails {
        name: ss_name.clone(),
        kind: "StatefulSet".to_string(),
        namespace: namespace.clone(),
        age: age_for(&stateful_set),
        ready: Some(format!("{}/{}", ready, desired)),
        status: status.to_string(),
        images,
        resource_totals,
        labels: key_values(labels),
        annotations: key_values(annotations),
        pods,
        jobs: Vec::new(),
        services: services_for(client.clone(), &namespace, &template_labels).await?,
        pvcs: pvcs_for_stateful_set(client, &namespace, pod_spec, &claim_templates, &pod_names)
            .await?,
        config_warnings,
        service_type: None,
        cluster_ip: None,
        external_ips: Vec::new(),
        internal_traffic_policy: None,
        ip_families: Vec::new(),
        service_selector: Vec::new(),
        service_ports: Vec::new(),
        pvc_capacity: None,
        pvc_storage_class: None,
        pvc_access_modes: Vec::new(),
        pvc_volume_name: None,
        has_previous_logs,
        default_service_account,
        host_network,
        host_pid,
        host_ipc,
        spread_verdict,
        containers: container_diagnostics,
    })
}

async fn workload_details_from_daemon_set(
    client: Client,
    namespace: String,
    daemon_set: DaemonSet,
) -> Result<WorkloadDetails, String> {
    let labels = daemon_set.meta().labels.clone().unwrap_or_default();
    let annotations = daemon_set.meta().annotations.clone().unwrap_or_default();
    let selector = daemon_set
        .spec
        .as_ref()
        .and_then(|spec| spec.selector.match_labels.clone())
        .unwrap_or_default();
    let template_labels = daemon_set
        .spec
        .as_ref()
        .and_then(|spec| spec.template.metadata.as_ref())
        .and_then(|metadata| metadata.labels.clone())
        .unwrap_or_default();
    let images = daemon_set
        .spec
        .as_ref()
        .and_then(|spec| spec.template.spec.as_ref())
        .map(container_images)
        .unwrap_or_default();
    let resource_totals = daemon_set
        .spec
        .as_ref()
        .and_then(|spec| spec.template.spec.as_ref())
        .map(resource_totals)
        .unwrap_or_default();
    let config_warnings = daemon_set
        .spec
        .as_ref()
        .and_then(|spec| spec.template.spec.as_ref())
        .map(config_warnings_for)
        .unwrap_or_default();
    let ready = daemon_set
        .status
        .as_ref()
        .map(|status| status.number_ready)
        .unwrap_or(0);
    let desired = daemon_set
        .status
        .as_ref()
        .map(|status| status.desired_number_scheduled)
        .unwrap_or(0);
    let status = if ready == desired && desired > 0 {
        "Running"
    } else {
        "Progressing"
    };

    let pod_spec = daemon_set
        .spec
        .as_ref()
        .and_then(|spec| spec.template.spec.as_ref());
    let container_diagnostics = pod_spec.map(container_diagnostics_for).unwrap_or_default();
    let default_service_account = pod_spec.map(uses_default_service_account).unwrap_or(true);
    let (host_network, host_pid, host_ipc) = pod_spec
        .map(host_namespace_flags)
        .unwrap_or((false, false, false));
    let (pods, _placements) = pods_for(client.clone(), &namespace, &selector).await?;
    let has_previous_logs = pods.iter().any(|p| p.has_previous_logs);
    Ok(WorkloadDetails {
        name: daemon_set.name_any(),
        kind: "DaemonSet".to_string(),
        namespace: namespace.clone(),
        age: age_for(&daemon_set),
        ready: Some(format!("{}/{}", ready, desired)),
        status: status.to_string(),
        images,
        resource_totals,
        labels: key_values(labels),
        annotations: key_values(annotations),
        pods,
        jobs: Vec::new(),
        services: services_for(client.clone(), &namespace, &template_labels).await?,
        pvcs: pvcs_for(client, &namespace, pod_spec).await?,
        config_warnings,
        service_type: None,
        cluster_ip: None,
        external_ips: Vec::new(),
        internal_traffic_policy: None,
        ip_families: Vec::new(),
        service_selector: Vec::new(),
        service_ports: Vec::new(),
        pvc_capacity: None,
        pvc_storage_class: None,
        pvc_access_modes: Vec::new(),
        pvc_volume_name: None,
        has_previous_logs,
        default_service_account,
        host_network,
        host_pid,
        host_ipc,
        spread_verdict: None,
        containers: container_diagnostics,
    })
}

fn pod_details(pod: Pod, namespace: String, status: &str) -> WorkloadDetails {
    let labels = pod.meta().labels.clone().unwrap_or_default();
    let annotations = pod.meta().annotations.clone().unwrap_or_default();

    let container_statuses = pod
        .status
        .as_ref()
        .and_then(|s| s.container_statuses.as_ref())
        .cloned()
        .unwrap_or_default();

    let init_container_statuses = pod
        .status
        .as_ref()
        .and_then(|s| s.init_container_statuses.as_ref())
        .cloned()
        .unwrap_or_default();

    let all_statuses: Vec<_> = init_container_statuses
        .iter()
        .chain(container_statuses.iter())
        .collect();

    let has_previous_logs = all_statuses.iter().any(|cs| {
        cs.last_state
            .as_ref()
            .map(|s| s.terminated.is_some())
            .unwrap_or(false)
    });

    let containers = all_statuses
        .iter()
        .map(|cs| {
            let ready = if cs.ready { "1/1" } else { "0/1" }.to_string();
            let container_status = if let Some(state) = &cs.state {
                if state.running.is_some() {
                    "Running".to_string()
                } else if let Some(terminated) = &state.terminated {
                    terminated
                        .reason
                        .clone()
                        .unwrap_or_else(|| "Terminated".to_string())
                } else if let Some(waiting) = &state.waiting {
                    waiting
                        .reason
                        .clone()
                        .unwrap_or_else(|| "Waiting".to_string())
                } else {
                    "Unknown".to_string()
                }
            } else {
                "Unknown".to_string()
            };
            let restart_reason = cs
                .last_state
                .as_ref()
                .and_then(|s| s.terminated.as_ref())
                .and_then(|t| t.reason.clone());
            PodDetails {
                name: cs.name.clone(),
                age: None,
                containers: ready,
                restarts: cs.restart_count,
                status: container_status,
                has_previous_logs: cs
                    .last_state
                    .as_ref()
                    .map(|s| s.terminated.is_some())
                    .unwrap_or(false),
                restart_reason,
            }
        })
        .collect();

    let config_warnings = pod
        .spec
        .as_ref()
        .map(config_warnings_for)
        .unwrap_or_default();
    let container_diagnostics = pod
        .spec
        .as_ref()
        .map(container_diagnostics_for)
        .unwrap_or_default();
    let default_service_account = pod
        .spec
        .as_ref()
        .map(uses_default_service_account)
        .unwrap_or(true);
    let (host_network, host_pid, host_ipc) = pod
        .spec
        .as_ref()
        .map(host_namespace_flags)
        .unwrap_or((false, false, false));

    WorkloadDetails {
        name: pod.name_any(),
        kind: "Pod".to_string(),
        namespace,
        age: age_for(&pod),
        ready: None,
        status: status.to_string(),
        images: Vec::new(),
        resource_totals: ResourceTotals::default(),
        labels: key_values(labels),
        annotations: key_values(annotations),
        pods: containers,
        jobs: Vec::new(),
        services: Vec::new(),
        pvcs: Vec::new(),
        config_warnings,
        service_type: None,
        cluster_ip: None,
        external_ips: Vec::new(),
        internal_traffic_policy: None,
        ip_families: Vec::new(),
        service_selector: Vec::new(),
        service_ports: Vec::new(),
        pvc_capacity: None,
        pvc_storage_class: None,
        pvc_access_modes: Vec::new(),
        pvc_volume_name: None,
        has_previous_logs,
        default_service_account,
        host_network,
        host_pid,
        host_ipc,
        spread_verdict: None,
        containers: container_diagnostics,
    }
}

fn service_details(service: Service, namespace: String) -> WorkloadDetails {
    let labels = service.meta().labels.clone().unwrap_or_default();
    let annotations = service.meta().annotations.clone().unwrap_or_default();
    let spec = service.spec.as_ref();
    let status = service.status.as_ref();

    let service_type = spec
        .and_then(|s| s.type_.clone())
        .unwrap_or_else(|| "ClusterIP".to_string());

    let cluster_ip = spec
        .and_then(|s| s.cluster_ip.clone())
        .filter(|ip| ip != "None" && !ip.is_empty());

    let external_ips = status
        .and_then(|s| s.load_balancer.as_ref())
        .and_then(|lb| lb.ingress.as_ref())
        .map(|ingresses| {
            ingresses
                .iter()
                .filter_map(|i| i.ip.clone().or_else(|| i.hostname.clone()))
                .collect()
        })
        .unwrap_or_default();

    let internal_traffic_policy = spec.and_then(|s| s.internal_traffic_policy.clone());

    let ip_families = spec.and_then(|s| s.ip_families.clone()).unwrap_or_default();

    let service_selector = spec
        .and_then(|s| s.selector.clone())
        .map(key_values)
        .unwrap_or_default();

    let service_ports = spec
        .and_then(|s| s.ports.as_ref())
        .map(|ports| {
            ports
                .iter()
                .map(|port| {
                    let target = port
                        .target_port
                        .as_ref()
                        .map(|t| format!(" -> {}", format_int_or_string(t)))
                        .unwrap_or_default();
                    let name = port
                        .name
                        .as_ref()
                        .map(|n| format!(" {}", n))
                        .unwrap_or_default();
                    ServicePortDetail {
                        port: port.port as u16,
                        display: format!("{}{}{}", port.port, target, name),
                    }
                })
                .collect()
        })
        .unwrap_or_default();

    WorkloadDetails {
        name: service.name_any(),
        kind: "Service".to_string(),
        namespace,
        age: age_for(&service),
        ready: None,
        status: "Active".to_string(),
        images: Vec::new(),
        resource_totals: ResourceTotals::default(),
        labels: key_values(labels),
        annotations: key_values(annotations),
        pods: Vec::new(),
        jobs: Vec::new(),
        services: Vec::new(),
        pvcs: Vec::new(),
        config_warnings: Vec::new(),
        service_type: Some(service_type),
        cluster_ip,
        external_ips,
        internal_traffic_policy,
        ip_families,
        service_selector,
        service_ports,
        pvc_capacity: None,
        pvc_storage_class: None,
        pvc_access_modes: Vec::new(),
        pvc_volume_name: None,
        has_previous_logs: false,
        default_service_account: false,
        host_network: false,
        host_pid: false,
        host_ipc: false,
        spread_verdict: None,
        containers: Vec::new(),
    }
}

fn pvc_details(pvc: PersistentVolumeClaim, namespace: String) -> WorkloadDetails {
    let labels = pvc.meta().labels.clone().unwrap_or_default();
    let annotations = pvc.meta().annotations.clone().unwrap_or_default();
    let status = pvc
        .status
        .as_ref()
        .and_then(|s| s.phase.clone())
        .unwrap_or_else(|| "Unknown".to_string());
    let capacity = pvc
        .status
        .as_ref()
        .and_then(|s| s.capacity.as_ref())
        .and_then(|c| c.get("storage"))
        .map(|q| q.0.clone());
    let storage_class = pvc.spec.as_ref().and_then(|s| s.storage_class_name.clone());
    let access_modes = pvc
        .spec
        .as_ref()
        .and_then(|s| s.access_modes.clone())
        .unwrap_or_default();
    let volume_name = pvc
        .spec
        .as_ref()
        .and_then(|s| s.volume_name.clone())
        .filter(|v| !v.is_empty());

    WorkloadDetails {
        name: pvc.name_any(),
        kind: "PersistentVolumeClaim".to_string(),
        namespace,
        age: age_for(&pvc),
        ready: None,
        status,
        images: Vec::new(),
        resource_totals: ResourceTotals::default(),
        labels: key_values(labels),
        annotations: key_values(annotations),
        pods: Vec::new(),
        jobs: Vec::new(),
        services: Vec::new(),
        pvcs: Vec::new(),
        config_warnings: Vec::new(),
        service_type: None,
        cluster_ip: None,
        external_ips: Vec::new(),
        internal_traffic_policy: None,
        ip_families: Vec::new(),
        service_selector: Vec::new(),
        service_ports: Vec::new(),
        pvc_capacity: capacity,
        pvc_storage_class: storage_class,
        pvc_access_modes: access_modes,
        pvc_volume_name: volume_name,
        has_previous_logs: false,
        default_service_account: false,
        host_network: false,
        host_pid: false,
        host_ipc: false,
        spread_verdict: None,
        containers: Vec::new(),
    }
}

fn generic_details<K>(
    item: K,
    kind: &str,
    namespace: String,
    status: &str,
    ready: Option<String>,
) -> WorkloadDetails
where
    K: ResourceExt,
{
    let labels = item.meta().labels.clone().unwrap_or_default();
    let annotations = item.meta().annotations.clone().unwrap_or_default();

    WorkloadDetails {
        name: item.name_any(),
        kind: kind.to_string(),
        namespace,
        age: age_for(&item),
        ready,
        status: status.to_string(),
        images: Vec::new(),
        resource_totals: ResourceTotals::default(),
        labels: key_values(labels),
        annotations: key_values(annotations),
        pods: Vec::new(),
        jobs: Vec::new(),
        services: Vec::new(),
        pvcs: Vec::new(),
        config_warnings: Vec::new(),
        service_type: None,
        cluster_ip: None,
        external_ips: Vec::new(),
        has_previous_logs: false,
        internal_traffic_policy: None,
        ip_families: Vec::new(),
        service_selector: Vec::new(),
        service_ports: Vec::new(),
        pvc_capacity: None,
        pvc_storage_class: None,
        pvc_access_modes: Vec::new(),
        pvc_volume_name: None,
        default_service_account: false,
        host_network: false,
        host_pid: false,
        host_ipc: false,
        spread_verdict: None,
        containers: Vec::new(),
    }
}

async fn jobs_for_cron_job(
    client: Client,
    namespace: &str,
    cron_job_name: &str,
) -> Result<Vec<ResourceSummary>, String> {
    let api: Api<Job> = Api::namespaced(client, namespace);
    let jobs = api.list(&ListParams::default()).await.map_err(kube_error)?;

    Ok(jobs
        .items
        .into_iter()
        .filter(|job| {
            job.meta()
                .owner_references
                .as_ref()
                .map(|refs| {
                    refs.iter()
                        .any(|r| r.kind == "CronJob" && r.name == cron_job_name)
                })
                .unwrap_or(false)
        })
        .map(|job| job_summary(job, "Job"))
        .collect())
}

async fn pods_for(
    client: Client,
    namespace: &str,
    selector: &BTreeMap<String, String>,
) -> Result<(Vec<PodDetails>, Vec<Option<String>>), String> {
    if selector.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }

    let api: Api<Pod> = Api::namespaced(client, namespace);
    let list = api
        .list(&ListParams::default().labels(&label_selector(selector)))
        .await
        .map_err(kube_error)?;

    let mut pods = list
        .items
        .into_iter()
        .map(|pod| {
            let node_name = pod.spec.as_ref().and_then(|spec| spec.node_name.clone());
            let statuses = pod
                .status
                .as_ref()
                .and_then(|status| status.container_statuses.as_ref());
            let ready = statuses
                .map(|statuses| statuses.iter().filter(|status| status.ready).count())
                .unwrap_or(0);
            let total = statuses.map(Vec::len).unwrap_or(0);
            let restarts = statuses
                .map(|statuses| statuses.iter().map(|status| status.restart_count).sum())
                .unwrap_or(0);
            let status = pod
                .status
                .as_ref()
                .and_then(|status| status.phase.clone())
                .unwrap_or_else(|| "Unknown".to_string());
            let has_previous_logs = pod
                .status
                .as_ref()
                .and_then(|s| s.container_statuses.as_ref())
                .map(|statuses| {
                    statuses.iter().any(|cs| {
                        cs.last_state
                            .as_ref()
                            .map(|s| s.terminated.is_some())
                            .unwrap_or(false)
                    })
                })
                .unwrap_or(false);
            let restart_reason = pod
                .status
                .as_ref()
                .and_then(|s| s.container_statuses.as_ref())
                .and_then(|statuses| {
                    statuses.iter().find_map(|cs| {
                        cs.last_state
                            .as_ref()
                            .and_then(|s| s.terminated.as_ref())
                            .and_then(|t| t.reason.clone())
                    })
                });

            (
                PodDetails {
                    name: pod.name_any(),
                    age: age_for(&pod),
                    containers: format!("{}/{}", ready, total),
                    restarts,
                    status,
                    has_previous_logs,
                    restart_reason,
                },
                node_name,
            )
        })
        .collect::<Vec<_>>();

    pods.sort_by(|left, right| left.0.name.cmp(&right.0.name));
    Ok(pods.into_iter().unzip())
}

fn classify_spread(
    placements: &[Option<String>],
    node_zone: &HashMap<String, String>,
) -> Option<String> {
    let nodes: Vec<&String> = placements.iter().filter_map(|p| p.as_ref()).collect();

    if nodes.len() <= 1 {
        return Some("SINGLE".to_string());
    }

    let unique_nodes: HashSet<&String> = nodes.iter().copied().collect();
    if unique_nodes.len() <= 1 {
        return Some("SPOF-NODE".to_string());
    }

    let zones: HashSet<&str> = nodes
        .iter()
        .filter_map(|node| node_zone.get(*node).map(|z| z.as_str()))
        .collect();
    if zones.len() <= 1 {
        return Some("SPOF-ZONE".to_string());
    }

    Some("SPREAD".to_string())
}

async fn node_zone_map(client: Client) -> Result<HashMap<String, String>, String> {
    let api: Api<Node> = Api::all(client);
    let nodes = api.list(&ListParams::default()).await.map_err(kube_error)?;

    Ok(nodes
        .items
        .into_iter()
        .filter_map(|node| {
            let name = node.metadata.name.clone()?;
            let labels = node.metadata.labels.as_ref();
            let zone = labels
                .and_then(|l| l.get("topology.kubernetes.io/zone"))
                .or_else(|| labels.and_then(|l| l.get("failure-domain.beta.kubernetes.io/zone")))
                .cloned();
            zone.map(|zone| (name, zone))
        })
        .collect())
}

async fn services_for(
    client: Client,
    namespace: &str,
    template_labels: &BTreeMap<String, String>,
) -> Result<Vec<ServiceDetails>, String> {
    let api: Api<Service> = Api::namespaced(client, namespace);
    let list = api.list(&ListParams::default()).await.map_err(kube_error)?;

    let mut services = list
        .items
        .into_iter()
        .filter(|service| {
            service
                .spec
                .as_ref()
                .and_then(|spec| spec.selector.as_ref())
                .is_some_and(|selector| selector_matches_labels(selector, template_labels))
        })
        .map(|service| {
            let spec = service.spec.as_ref();
            ServiceDetails {
                name: service.name_any(),
                service_type: spec
                    .and_then(|spec| spec.type_.clone())
                    .unwrap_or_else(|| "ClusterIP".to_string()),
                ports: spec
                    .and_then(|spec| spec.ports.as_ref())
                    .map(|ports| {
                        ports
                            .iter()
                            .map(|port| {
                                let target = port
                                    .target_port
                                    .as_ref()
                                    .map(|target| format!(" -> {}", format_int_or_string(target)))
                                    .unwrap_or_default();
                                let name = port
                                    .name
                                    .as_ref()
                                    .map(|name| format!(" {}", name))
                                    .unwrap_or_default();
                                format!("{}{}{}", port.port, target, name)
                            })
                            .collect()
                    })
                    .unwrap_or_default(),
            }
        })
        .collect::<Vec<_>>();

    services.sort_by(|left, right| left.name.cmp(&right.name));
    Ok(services)
}

async fn pvcs_for(
    client: Client,
    namespace: &str,
    pod_spec: Option<&k8s_openapi::api::core::v1::PodSpec>,
) -> Result<Vec<PvcInfo>, String> {
    let Some(pod_spec) = pod_spec else {
        return Ok(Vec::new());
    };

    let pvc_volumes: HashMap<String, String> = pod_spec
        .volumes
        .iter()
        .flatten()
        .filter_map(|v| {
            v.persistent_volume_claim
                .as_ref()
                .map(|pvc| (v.name.clone(), pvc.claim_name.clone()))
        })
        .collect();

    if pvc_volumes.is_empty() {
        return Ok(Vec::new());
    }

    let mut mount_map: HashMap<String, Vec<String>> = HashMap::new();
    for container in pod_spec
        .containers
        .iter()
        .chain(pod_spec.init_containers.iter().flatten())
    {
        for mount in container.volume_mounts.iter().flatten() {
            if pvc_volumes.contains_key(&mount.name) {
                mount_map
                    .entry(mount.name.clone())
                    .or_default()
                    .push(mount.mount_path.clone());
            }
        }
    }

    let api: Api<PersistentVolumeClaim> = Api::namespaced(client, namespace);
    let mut result = Vec::new();

    for (volume_name, claim_name) in &pvc_volumes {
        let Ok(pvc) = api.get(claim_name).await else {
            continue;
        };
        result.push(PvcInfo {
            name: claim_name.clone(),
            status: pvc
                .status
                .as_ref()
                .and_then(|s| s.phase.clone())
                .unwrap_or_else(|| "Unknown".to_string()),
            capacity: pvc
                .status
                .as_ref()
                .and_then(|s| s.capacity.as_ref())
                .and_then(|c| c.get("storage"))
                .map(|q| q.0.clone())
                .unwrap_or_else(|| "-".to_string()),
            storage_class: pvc
                .spec
                .as_ref()
                .and_then(|s| s.storage_class_name.clone())
                .unwrap_or_else(|| "-".to_string()),
            access_modes: pvc
                .spec
                .as_ref()
                .and_then(|s| s.access_modes.clone())
                .unwrap_or_default(),
            mount_paths: mount_map.get(volume_name).cloned().unwrap_or_default(),
        });
    }

    result.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(result)
}

async fn pvcs_for_stateful_set(
    client: Client,
    namespace: &str,
    pod_spec: Option<&k8s_openapi::api::core::v1::PodSpec>,
    claim_templates: &[PersistentVolumeClaim],
    pod_names: &[String],
) -> Result<Vec<PvcInfo>, String> {
    // Build mount map from all container volumeMounts (claim templates are referenced by name)
    let mut mount_map: HashMap<String, Vec<String>> = HashMap::new();
    if let Some(spec) = pod_spec {
        for container in spec
            .containers
            .iter()
            .chain(spec.init_containers.iter().flatten())
        {
            for mount in container.volume_mounts.iter().flatten() {
                mount_map
                    .entry(mount.name.clone())
                    .or_default()
                    .push(mount.mount_path.clone());
            }
        }
    }

    let api: Api<PersistentVolumeClaim> = Api::namespaced(client.clone(), namespace);
    let mut result = Vec::new();

    for template in claim_templates {
        let template_name = template.name_any();
        let storage_class = template
            .spec
            .as_ref()
            .and_then(|s| s.storage_class_name.clone())
            .unwrap_or_else(|| "-".to_string());
        let access_modes = template
            .spec
            .as_ref()
            .and_then(|s| s.access_modes.clone())
            .unwrap_or_default();
        let template_capacity = template
            .spec
            .as_ref()
            .and_then(|s| s.resources.as_ref())
            .and_then(|r| r.requests.as_ref())
            .and_then(|r| r.get("storage"))
            .map(|q| q.0.clone())
            .unwrap_or_else(|| "-".to_string());
        let mount_paths = mount_map.get(&template_name).cloned().unwrap_or_default();

        // One PVC per pod: {templateName}-{podName}
        for pod_name in pod_names {
            let pvc_name = format!("{}-{}", template_name, pod_name);
            let (status, capacity) = if let Ok(pvc) = api.get(&pvc_name).await {
                let s = pvc
                    .status
                    .as_ref()
                    .and_then(|s| s.phase.clone())
                    .unwrap_or_else(|| "Unknown".to_string());
                let c = pvc
                    .status
                    .as_ref()
                    .and_then(|s| s.capacity.as_ref())
                    .and_then(|c| c.get("storage"))
                    .map(|q| q.0.clone())
                    .unwrap_or_else(|| template_capacity.clone());
                (s, c)
            } else {
                ("Pending".to_string(), template_capacity.clone())
            };
            result.push(PvcInfo {
                name: pvc_name,
                status,
                capacity,
                storage_class: storage_class.clone(),
                access_modes: access_modes.clone(),
                mount_paths: mount_paths.clone(),
            });
        }
    }

    // Also handle any explicit PVC volumes in the pod spec
    let mut extra = pvcs_for(client, namespace, pod_spec).await?;
    result.append(&mut extra);
    result.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(result)
}

async fn workload_selector(
    client: Client,
    namespace: &str,
    kind: &str,
    name: &str,
) -> Result<BTreeMap<String, String>, String> {
    match kind {
        "Deployment" => {
            let api: Api<Deployment> = Api::namespaced(client, namespace);
            let deployment = api.get(name).await.map_err(kube_error)?;
            Ok(deployment
                .spec
                .and_then(|spec| spec.selector.match_labels)
                .unwrap_or_default())
        }
        "StatefulSet" => {
            let api: Api<StatefulSet> = Api::namespaced(client, namespace);
            let stateful_set = api.get(name).await.map_err(kube_error)?;
            Ok(stateful_set
                .spec
                .and_then(|spec| spec.selector.match_labels)
                .unwrap_or_default())
        }
        "DaemonSet" => {
            let api: Api<DaemonSet> = Api::namespaced(client, namespace);
            let daemon_set = api.get(name).await.map_err(kube_error)?;
            Ok(daemon_set
                .spec
                .and_then(|spec| spec.selector.match_labels)
                .unwrap_or_default())
        }
        "Job" => {
            let api: Api<Job> = Api::namespaced(client, namespace);
            let job = api.get(name).await.map_err(kube_error)?;
            Ok(job
                .spec
                .and_then(|spec| spec.selector)
                .and_then(|selector| selector.match_labels)
                .unwrap_or_default())
        }
        _ => Err(format!("Logs are not available for kind `{}` yet.", kind)),
    }
}

#[tauri::command]
async fn start_port_forward(
    port_forwards: State<'_, PortForwards>,
    context: String,
    namespace: String,
    pod_name: String,
    remote_port: u16,
    local_port: Option<u16>,
) -> Result<PortForwardInfo, String> {
    let client = client_for_context(&context).await?;
    let bind_addr = format!("127.0.0.1:{}", local_port.unwrap_or(0));
    let listener = tokio::net::TcpListener::bind(&bind_addr)
        .await
        .map_err(|e| format!("Failed to bind local port: {}", e))?;
    let actual_port = listener.local_addr().map_err(|e| e.to_string())?.port();

    let id = format!(
        "{}-{}-{}-{}",
        namespace,
        pod_name,
        remote_port,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0)
    );

    let ns = namespace.clone();
    let pn = pod_name.clone();
    let task = tauri::async_runtime::spawn(async move {
        let pods: Api<Pod> = Api::namespaced(client, &ns);
        loop {
            let Ok((mut tcp_stream, _)) = listener.accept().await else {
                break;
            };
            let pods = pods.clone();
            let pn = pn.clone();
            tauri::async_runtime::spawn(async move {
                let Ok(mut pf) = pods.portforward(&pn, &[remote_port]).await else {
                    return;
                };
                let Some(mut kube_stream) = pf.take_stream(remote_port) else {
                    return;
                };
                let _ = tokio::io::copy_bidirectional(&mut tcp_stream, &mut kube_stream).await;
                drop(pf);
            });
        }
    });

    let info = PortForwardInfo {
        id: id.clone(),
        pod_name: pod_name.clone(),
        namespace: namespace.clone(),
        local_port: actual_port,
        remote_port,
        service_name: None,
    };

    port_forwards
        .0
        .lock()
        .map_err(|_| "Lock failed".to_string())?
        .insert(
            id,
            PortForwardHandle {
                local_port: actual_port,
                pod_name,
                namespace,
                remote_port,
                service_name: None,
                task,
            },
        );

    Ok(info)
}

#[tauri::command]
fn stop_port_forward(port_forwards: State<'_, PortForwards>, id: String) -> Result<(), String> {
    let Ok(mut forwards) = port_forwards.0.lock() else {
        return Ok(());
    };
    if let Some(handle) = forwards.remove(&id) {
        handle.task.abort();
    }
    Ok(())
}

#[tauri::command]
fn list_port_forwards(
    port_forwards: State<'_, PortForwards>,
) -> Result<Vec<PortForwardInfo>, String> {
    let forwards = port_forwards
        .0
        .lock()
        .map_err(|_| "Lock failed".to_string())?;
    let mut list: Vec<PortForwardInfo> = forwards
        .iter()
        .map(|(id, h)| PortForwardInfo {
            id: id.clone(),
            pod_name: h.pod_name.clone(),
            namespace: h.namespace.clone(),
            local_port: h.local_port,
            remote_port: h.remote_port,
            service_name: h.service_name.clone(),
        })
        .collect();
    list.sort_by(|a, b| a.local_port.cmp(&b.local_port));
    Ok(list)
}

#[tauri::command]
async fn start_service_port_forward(
    port_forwards: State<'_, PortForwards>,
    context: String,
    namespace: String,
    service_name: String,
    service_port: u16,
    local_port: Option<u16>,
) -> Result<PortForwardInfo, String> {
    let client = client_for_context(&context).await?;

    let svc_api: Api<Service> = Api::namespaced(client.clone(), &namespace);
    let service = svc_api.get(&service_name).await.map_err(kube_error)?;
    let spec = service.spec.as_ref().ok_or("Service has no spec")?;

    let svc_port = spec
        .ports
        .as_ref()
        .and_then(|ports| ports.iter().find(|p| p.port as u16 == service_port))
        .ok_or_else(|| format!("Port {} not found on service", service_port))?;

    let target_port: u16 = match svc_port.target_port.as_ref() {
        Some(IntOrString::Int(n)) => *n as u16,
        Some(IntOrString::String(_)) => service_port,
        None => service_port,
    };

    let selector = spec.selector.clone().unwrap_or_default();
    if selector.is_empty() {
        return Err("Service has no selector — cannot resolve a pod".to_string());
    }

    let pods_api: Api<Pod> = Api::namespaced(client.clone(), &namespace);
    let pods = pods_api
        .list(&ListParams::default().labels(&label_selector(&selector)))
        .await
        .map_err(kube_error)?;

    let pod = pods
        .items
        .into_iter()
        .find(|p| {
            p.status
                .as_ref()
                .and_then(|s| s.conditions.as_ref())
                .is_some_and(|conds| {
                    conds
                        .iter()
                        .any(|c| c.type_ == "Ready" && c.status == "True")
                })
        })
        .ok_or("No ready pod found for this service")?;

    let pod_name = pod.name_any();

    let bind_addr = format!("127.0.0.1:{}", local_port.unwrap_or(0));
    let listener = tokio::net::TcpListener::bind(&bind_addr)
        .await
        .map_err(|e| format!("Failed to bind local port: {}", e))?;
    let actual_port = listener.local_addr().map_err(|e| e.to_string())?.port();

    let id = format!(
        "{}-{}-{}-{}",
        namespace,
        service_name,
        service_port,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0)
    );

    let ns = namespace.clone();
    let pn = pod_name.clone();
    let task = tauri::async_runtime::spawn(async move {
        let pods: Api<Pod> = Api::namespaced(client, &ns);
        loop {
            let Ok((mut tcp_stream, _)) = listener.accept().await else {
                break;
            };
            let pods = pods.clone();
            let pn = pn.clone();
            tauri::async_runtime::spawn(async move {
                let Ok(mut pf) = pods.portforward(&pn, &[target_port]).await else {
                    return;
                };
                let Some(mut kube_stream) = pf.take_stream(target_port) else {
                    return;
                };
                let _ = tokio::io::copy_bidirectional(&mut tcp_stream, &mut kube_stream).await;
                drop(pf);
            });
        }
    });

    let info = PortForwardInfo {
        id: id.clone(),
        pod_name: pod_name.clone(),
        namespace: namespace.clone(),
        local_port: actual_port,
        remote_port: service_port,
        service_name: Some(service_name.clone()),
    };

    port_forwards
        .0
        .lock()
        .map_err(|_| "Lock failed".to_string())?
        .insert(
            id,
            PortForwardHandle {
                local_port: actual_port,
                pod_name,
                namespace,
                remote_port: service_port,
                service_name: Some(service_name),
                task,
            },
        );

    Ok(info)
}

#[tauri::command]
async fn start_exec_session(
    app: AppHandle,
    exec_sessions: State<'_, ExecSessions>,
    context: String,
    namespace: String,
    pod_name: String,
    container: Option<String>,
) -> Result<String, String> {
    let client = client_for_context(&context).await?;
    let session_id = format!(
        "{}-{}-{}",
        namespace,
        pod_name,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0)
    );

    let (stdin_tx, stdin_rx) = mpsc::channel::<String>(64);
    let (resize_tx, resize_rx) = mpsc::channel::<(u16, u16)>(8);

    let sid = session_id.clone();
    let pod_name_task = pod_name.clone();
    let namespace_task = namespace.clone();
    let container_task = container.clone();
    let sessions_arc = exec_sessions.0.clone();
    let sid_cleanup = session_id.clone();
    let task = tauri::async_runtime::spawn(async move {
        run_exec_session(
            app,
            client,
            namespace_task,
            pod_name_task,
            container_task,
            sid,
            stdin_rx,
            resize_rx,
        )
        .await;
        // Auto-remove when the session ends naturally (abort skips this code)
        if let Ok(mut s) = sessions_arc.lock() {
            s.remove(&sid_cleanup);
        }
    });

    exec_sessions
        .0
        .lock()
        .map_err(|_| "Lock failed".to_string())?
        .insert(
            session_id.clone(),
            ExecHandle {
                stdin_tx,
                resize_tx,
                task,
                pod_name,
                namespace,
                container,
            },
        );

    Ok(session_id)
}

async fn run_exec_session(
    app: AppHandle,
    client: Client,
    namespace: String,
    pod_name: String,
    container: Option<String>,
    session_id: String,
    mut stdin_rx: mpsc::Receiver<String>,
    mut resize_rx: mpsc::Receiver<(u16, u16)>,
) {
    let pods: Api<Pod> = Api::namespaced(client, &namespace);
    let mut ap = AttachParams::interactive_tty();
    if let Some(c) = container {
        ap = ap.container(c);
    }

    let mut attached = match pods.exec(&pod_name, vec!["/bin/sh"], &ap).await {
        Ok(a) => a,
        Err(e) => {
            let _ = app.emit(
                &format!("exec-output-{}", session_id),
                format!("\r\nError starting exec: {}\r\n", e),
            );
            let _ = app.emit(&format!("exec-ended-{}", session_id), ());
            return;
        }
    };

    let mut stdin = match attached.stdin() {
        Some(s) => s,
        None => {
            let _ = app.emit(
                &format!("exec-output-{}", session_id),
                "\r\nFailed to open stdin\r\n".to_string(),
            );
            let _ = app.emit(&format!("exec-ended-{}", session_id), ());
            return;
        }
    };
    let mut stdout = match attached.stdout() {
        Some(s) => s,
        None => {
            let _ = app.emit(
                &format!("exec-output-{}", session_id),
                "\r\nFailed to open stdout\r\n".to_string(),
            );
            let _ = app.emit(&format!("exec-ended-{}", session_id), ());
            return;
        }
    };
    let mut resize_sink = attached.terminal_size();
    let mut buf = vec![0u8; 4096];
    let mut resize_active = true;

    // Single loop with select! so aborting this task cleanly drops stdin, stdout,
    // and resize_sink — properly closing the WebSocket exec session.
    loop {
        tokio::select! {
            data = stdin_rx.recv() => {
                match data {
                    Some(d) => {
                        if stdin.write_all(d.as_bytes()).await.is_err() {
                            break;
                        }
                        let _ = stdin.flush().await;
                    }
                    // stdin_tx dropped (stop_exec_session called) → exit loop
                    None => break,
                }
            }
            maybe_resize = resize_rx.recv(), if resize_active => {
                match maybe_resize {
                    Some((rows, cols)) => {
                        if let Some(ref mut sink) = resize_sink {
                            let _ = sink.send(TerminalSize { width: cols, height: rows }).await;
                        }
                    }
                    None => resize_active = false,
                }
            }
            result = stdout.read(&mut buf) => {
                match result {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        let data = String::from_utf8_lossy(&buf[..n]).to_string();
                        let _ = app.emit(&format!("exec-output-{}", session_id), data);
                    }
                }
            }
        }
    }

    let _ = app.emit(&format!("exec-ended-{}", session_id), ());
}

#[tauri::command]
async fn send_exec_input(
    exec_sessions: State<'_, ExecSessions>,
    session_id: String,
    data: String,
) -> Result<(), String> {
    let tx = exec_sessions
        .0
        .lock()
        .map_err(|_| "Lock failed".to_string())?
        .get(&session_id)
        .map(|h| h.stdin_tx.clone());

    if let Some(tx) = tx {
        tx.send(data).await.map_err(|e| e.to_string())?;
    }
    Ok(())
}

#[tauri::command]
async fn resize_exec(
    exec_sessions: State<'_, ExecSessions>,
    session_id: String,
    rows: u16,
    cols: u16,
) -> Result<(), String> {
    let tx = exec_sessions
        .0
        .lock()
        .map_err(|_| "Lock failed".to_string())?
        .get(&session_id)
        .map(|h| h.resize_tx.clone());

    if let Some(tx) = tx {
        tx.send((rows, cols)).await.map_err(|e| e.to_string())?;
    }
    Ok(())
}

#[tauri::command]
fn stop_exec_session(
    exec_sessions: State<'_, ExecSessions>,
    session_id: String,
) -> Result<(), String> {
    let Ok(mut sessions) = exec_sessions.0.lock() else {
        return Ok(());
    };
    if let Some(handle) = sessions.remove(&session_id) {
        handle.task.abort();
    }
    Ok(())
}

#[tauri::command]
fn list_exec_sessions(
    exec_sessions: State<'_, ExecSessions>,
) -> Result<Vec<ExecSessionInfo>, String> {
    let sessions = exec_sessions
        .0
        .lock()
        .map_err(|_| "Lock failed".to_string())?;
    let list: Vec<ExecSessionInfo> = sessions
        .iter()
        .map(|(id, h)| ExecSessionInfo {
            id: id.clone(),
            pod_name: h.pod_name.clone(),
            namespace: h.namespace.clone(),
            container: h.container.clone(),
        })
        .collect();
    Ok(list)
}

fn abort_log_stream(streams: &State<'_, LogStreams>, stream_id: &str) {
    let Ok(mut streams) = streams.0.lock() else {
        return;
    };

    if let Some(handles) = streams.remove(stream_id) {
        for handle in handles {
            handle.abort();
        }
    }
}

fn event_summary(event: CoreEvent) -> EventSummary {
    let source = event
        .reporting_component
        .clone()
        .or_else(|| {
            event
                .source
                .as_ref()
                .and_then(|source| source.component.clone())
        })
        .unwrap_or_else(|| "-".to_string());
    let last_seen = event
        .last_timestamp
        .as_ref()
        .map(|time| age(time.0.timestamp()))
        .or_else(|| {
            event
                .event_time
                .as_ref()
                .map(|time| age(time.0.timestamp()))
        })
        .or_else(|| {
            event
                .first_timestamp
                .as_ref()
                .map(|time| age(time.0.timestamp()))
        })
        .unwrap_or_else(|| "-".to_string());

    EventSummary {
        event_type: event.type_.unwrap_or_else(|| "Normal".to_string()),
        reason: event.reason.unwrap_or_else(|| "-".to_string()),
        message: event.message.unwrap_or_else(|| "-".to_string()),
        count: event.count.unwrap_or(1),
        source,
        last_seen,
    }
}

fn custom_resource_columns(resource: &CrdResource, show_namespace: bool) -> Vec<String> {
    let mut columns = if resource.scope == "Namespaced" && show_namespace {
        vec!["Namespace".to_string(), "Name".to_string()]
    } else {
        vec!["Name".to_string()]
    };

    columns.extend(
        resource
            .printer_columns
            .iter()
            .filter(|column| column.name.to_lowercase() != "age")
            .map(|column| column.name.clone()),
    );
    columns.push("Age".to_string());
    columns
}

fn custom_resource_row(
    resource: &CrdResource,
    object: DynamicObject,
    show_namespace: bool,
) -> Vec<String> {
    let value = serde_json::to_value(&object).unwrap_or_default();
    let mut row = if resource.scope == "Namespaced" && show_namespace {
        vec![
            object.namespace().unwrap_or_else(|| "-".to_string()),
            object.name_any(),
        ]
    } else {
        vec![object.name_any()]
    };

    row.extend(
        resource
            .printer_columns
            .iter()
            .filter(|column| column.name.to_lowercase() != "age")
            .map(|column| print_json_path(&value, &column.json_path)),
    );
    row.push(age_for(&object).unwrap_or_else(|| "-".to_string()));
    row
}

fn print_json_path(value: &serde_json::Value, json_path: &str) -> String {
    let Some(value) = value_at_json_path(value, json_path) else {
        return "-".to_string();
    };

    match value {
        serde_json::Value::Null => "-".to_string(),
        serde_json::Value::String(value) => {
            if looks_like_rfc3339(value) {
                relative_future(value)
            } else {
                value.clone()
            }
        }
        serde_json::Value::Number(value) => value.to_string(),
        serde_json::Value::Bool(value) => value.to_string(),
        serde_json::Value::Array(values) => {
            let values = values
                .iter()
                .map(json_scalar_to_string)
                .filter(|value| value != "-")
                .collect::<Vec<_>>();

            if values.is_empty() {
                "-".to_string()
            } else {
                values.join(", ")
            }
        }
        serde_json::Value::Object(_) => value.to_string(),
    }
}

fn json_scalar_to_string(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::Null => "-".to_string(),
        serde_json::Value::String(value) => value.clone(),
        serde_json::Value::Number(value) => value.to_string(),
        serde_json::Value::Bool(value) => value.to_string(),
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => value.to_string(),
    }
}

fn value_at_json_path<'a>(
    value: &'a serde_json::Value,
    json_path: &str,
) -> Option<&'a serde_json::Value> {
    let mut current = value;
    let path = json_path
        .trim()
        .trim_start_matches('.')
        .trim_start_matches('$')
        .trim_start_matches('.');

    for segment in split_json_path(path) {
        if segment.is_empty() {
            continue;
        }
        current = descend_json_path_segment(current, &segment)?;
    }

    Some(current)
}

fn split_json_path(path: &str) -> Vec<String> {
    let mut segments = Vec::new();
    let mut current = String::new();
    let mut bracket_depth: usize = 0;

    for character in path.chars() {
        match character {
            '.' if bracket_depth == 0 => {
                if !current.is_empty() {
                    segments.push(current);
                    current = String::new();
                }
            }
            '[' => {
                bracket_depth += 1;
                current.push(character);
            }
            ']' => {
                bracket_depth = bracket_depth.saturating_sub(1);
                current.push(character);
            }
            _ => current.push(character),
        }
    }

    if !current.is_empty() {
        segments.push(current);
    }

    segments
}

fn descend_json_path_segment<'a>(
    value: &'a serde_json::Value,
    segment: &str,
) -> Option<&'a serde_json::Value> {
    if let Some((field, rest)) = segment.split_once('[') {
        let current = if field.is_empty() {
            value
        } else {
            value.get(field)?
        };
        let selector = rest.trim_end_matches(']');

        if let Ok(index) = selector.parse::<usize>() {
            return current.get(index);
        }

        if let Some((filter_key, filter_value)) = parse_json_path_filter(selector) {
            return current.as_array()?.iter().find(|item| {
                item.get(&filter_key)
                    .and_then(|value| value.as_str())
                    .is_some_and(|value| value == filter_value)
            });
        }

        return None;
    }

    value.get(segment)
}

fn parse_json_path_filter(selector: &str) -> Option<(String, String)> {
    let expression = selector.strip_prefix("?(@.")?.strip_suffix(')')?;
    let (key, value) = expression.split_once("==")?;
    let value = value
        .trim()
        .trim_matches('"')
        .trim_matches('\'')
        .to_string();

    Some((key.trim().to_string(), value))
}

fn looks_like_rfc3339(value: &str) -> bool {
    value.len() >= 20
        && value.get(4..5) == Some("-")
        && value.get(10..11) == Some("T")
        && chrono::DateTime::parse_from_rfc3339(value).is_ok()
}

fn relative_future(value: &str) -> String {
    let Ok(date) = chrono::DateTime::parse_from_rfc3339(value) else {
        return value.to_string();
    };
    let now = chrono::Utc::now();
    let seconds = date.timestamp() - now.timestamp();
    let prefix = if seconds >= 0 { "in " } else { "" };
    let seconds = seconds.abs();
    let (amount, suffix) = if seconds < 172_800 {
        ((seconds / 3_600).max(1), "h")
    } else if seconds < 5_184_000 {
        (seconds / 86_400, "d")
    } else {
        (seconds / 2_592_000, "mo")
    };

    format!("{}{}{}", prefix, amount, suffix)
}

fn container_images(pod_spec: &k8s_openapi::api::core::v1::PodSpec) -> Vec<String> {
    pod_spec
        .containers
        .iter()
        .map(|container| {
            format!(
                "{}  {}",
                container.name,
                container.image.as_deref().unwrap_or("-")
            )
        })
        .collect()
}

fn resource_totals(pod_spec: &k8s_openapi::api::core::v1::PodSpec) -> ResourceTotals {
    let mut cpu_requested = 0.0;
    let mut cpu_limited = 0.0;
    let mut memory_requested = 0.0;
    let mut memory_limited = 0.0;

    for container in &pod_spec.containers {
        let Some(resources) = &container.resources else {
            continue;
        };

        if let Some(requests) = &resources.requests {
            cpu_requested += requests
                .get("cpu")
                .and_then(|quantity| parse_cpu(&quantity.0))
                .unwrap_or(0.0);
            memory_requested += requests
                .get("memory")
                .and_then(|quantity| parse_memory_mib(&quantity.0))
                .unwrap_or(0.0);
        }

        if let Some(limits) = &resources.limits {
            cpu_limited += limits
                .get("cpu")
                .and_then(|quantity| parse_cpu(&quantity.0))
                .unwrap_or(0.0);
            memory_limited += limits
                .get("memory")
                .and_then(|quantity| parse_memory_mib(&quantity.0))
                .unwrap_or(0.0);
        }
    }

    ResourceTotals {
        cpu_requested: format_cpu(cpu_requested),
        cpu_limited: format_cpu(cpu_limited),
        memory_requested: format_memory(memory_requested),
        memory_limited: format_memory(memory_limited),
    }
}

fn config_warnings_for(pod_spec: &k8s_openapi::api::core::v1::PodSpec) -> Vec<ConfigWarning> {
    pod_spec
        .containers
        .iter()
        .flat_map(|container| {
            let mut warnings = Vec::new();
            match &container.resources {
                None => {
                    warnings.push(ConfigWarning {
                        container: container.name.clone(),
                        message: "No resource requests or limits set".to_string(),
                    });
                }
                Some(resources) => {
                    if resources.requests.is_none() {
                        warnings.push(ConfigWarning {
                            container: container.name.clone(),
                            message: "No resource requests set".to_string(),
                        });
                    }
                    if resources.limits.is_none() {
                        warnings.push(ConfigWarning {
                            container: container.name.clone(),
                            message: "No resource limits set".to_string(),
                        });
                    }
                }
            }
            warnings
        })
        .collect()
}

fn container_diagnostics_for(
    pod_spec: &k8s_openapi::api::core::v1::PodSpec,
) -> Vec<ContainerDiagnostics> {
    pod_spec
        .containers
        .iter()
        .map(|container| {
            let privileged = container
                .security_context
                .as_ref()
                .and_then(|sc| sc.privileged)
                .unwrap_or(false);
            ContainerDiagnostics {
                container: container.name.clone(),
                has_readiness_probe: container.readiness_probe.is_some(),
                has_liveness_probe: container.liveness_probe.is_some(),
                has_startup_probe: container.startup_probe.is_some(),
                privileged,
            }
        })
        .collect()
}

fn uses_default_service_account(pod_spec: &k8s_openapi::api::core::v1::PodSpec) -> bool {
    match pod_spec.service_account_name.as_deref() {
        None => true,
        Some("") => true,
        Some("default") => true,
        Some(_) => false,
    }
}

fn host_namespace_flags(pod_spec: &k8s_openapi::api::core::v1::PodSpec) -> (bool, bool, bool) {
    (
        pod_spec.host_network.unwrap_or(false),
        pod_spec.host_pid.unwrap_or(false),
        pod_spec.host_ipc.unwrap_or(false),
    )
}

fn parse_cpu(value: &str) -> Option<f64> {
    if let Some(millicores) = value.strip_suffix('m') {
        return millicores.parse::<f64>().ok().map(|value| value / 1000.0);
    }

    value.parse::<f64>().ok()
}

fn parse_memory_mib(value: &str) -> Option<f64> {
    let units = [
        ("Ki", 1.0 / 1024.0),
        ("Mi", 1.0),
        ("Gi", 1024.0),
        ("Ti", 1024.0 * 1024.0),
        ("K", 1000.0 / 1024.0 / 1024.0),
        ("M", 1000.0 * 1000.0 / 1024.0 / 1024.0),
        ("G", 1000.0 * 1000.0 * 1000.0 / 1024.0 / 1024.0),
    ];

    for (suffix, multiplier) in units {
        if let Some(amount) = value.strip_suffix(suffix) {
            return amount.parse::<f64>().ok().map(|amount| amount * multiplier);
        }
    }

    value
        .parse::<f64>()
        .ok()
        .map(|bytes| bytes / 1024.0 / 1024.0)
}

fn format_cpu(value: f64) -> String {
    if value <= 0.0 {
        "-".to_string()
    } else if value < 1.0 {
        format!("{:.0}m", value * 1000.0)
    } else {
        format!("{:.2}", value)
    }
}

fn format_memory(value: f64) -> String {
    if value <= 0.0 {
        "-".to_string()
    } else if value >= 1024.0 {
        format!("{:.2}Gi", value / 1024.0)
    } else {
        format!("{:.0}Mi", value)
    }
}

fn format_int_or_string(value: &IntOrString) -> String {
    match value {
        IntOrString::Int(value) => value.to_string(),
        IntOrString::String(value) => value.clone(),
    }
}

fn key_values(values: BTreeMap<String, String>) -> Vec<KeyValue> {
    values
        .into_iter()
        .map(|(key, value)| KeyValue { key, value })
        .collect()
}

fn label_selector(labels: &BTreeMap<String, String>) -> String {
    labels
        .iter()
        .map(|(key, value)| format!("{}={}", key, value))
        .collect::<Vec<_>>()
        .join(",")
}

fn selector_matches_labels(
    selector: &BTreeMap<String, String>,
    labels: &BTreeMap<String, String>,
) -> bool {
    !selector.is_empty()
        && selector
            .iter()
            .all(|(key, value)| labels.get(key) == Some(value))
}

fn daemon_set_summary(item: DaemonSet, kind: &'static str) -> ResourceSummary {
    let ready = item
        .status
        .as_ref()
        .map(|status| status.number_ready)
        .unwrap_or(0);
    let desired = item
        .status
        .as_ref()
        .map(|status| status.desired_number_scheduled)
        .unwrap_or(0);

    workload_summary(item, kind, ready, desired)
}

fn node_summary(node: Node) -> ResourceSummary {
    let ready_condition = node
        .status
        .as_ref()
        .and_then(|s| s.conditions.as_ref())
        .and_then(|conditions| conditions.iter().find(|c| c.type_ == "Ready"));

    let status = match ready_condition.map(|c| c.status.as_str()) {
        Some("True") => "Ready",
        Some("False") => "NotReady",
        _ => "Unknown",
    };

    let version = node
        .status
        .as_ref()
        .and_then(|s| s.node_info.as_ref())
        .map(|info| info.kubelet_version.clone())
        .unwrap_or_default();

    ResourceSummary {
        name: node.name_any(),
        namespace: None,
        ready: if version.is_empty() {
            None
        } else {
            Some(version)
        },
        status: status.to_string(),
        age: age_for(&node),
        kind: "Node".to_string(),
    }
}

fn replica_set_summary(item: ReplicaSet, kind: &'static str) -> ResourceSummary {
    let ready = item
        .status
        .as_ref()
        .and_then(|s| s.ready_replicas)
        .unwrap_or(0);
    let desired = item.spec.as_ref().and_then(|s| s.replicas).unwrap_or(0);
    workload_summary(item, kind, ready, desired)
}

fn workload_summary<K>(item: K, kind: &'static str, ready: i32, desired: i32) -> ResourceSummary
where
    K: ResourceExt,
{
    let status = if ready == desired && desired > 0 {
        "Running"
    } else {
        "Progressing"
    };

    ResourceSummary {
        name: item.name_any(),
        namespace: item.namespace(),
        ready: Some(format!("{}/{}", ready, desired)),
        status: status.to_string(),
        age: age_for(&item),
        kind: kind.to_string(),
    }
}

fn pod_summary(item: Pod, kind: &'static str) -> ResourceSummary {
    let statuses = item
        .status
        .as_ref()
        .and_then(|status| status.container_statuses.as_ref());
    let ready = statuses.map(|statuses| {
        let ready = statuses.iter().filter(|status| status.ready).count();
        format!("{}/{}", ready, statuses.len())
    });
    let status = item
        .status
        .as_ref()
        .and_then(|status| status.phase.clone())
        .unwrap_or_else(|| "Unknown".to_string());

    ResourceSummary {
        name: item.name_any(),
        namespace: item.namespace(),
        ready,
        status,
        age: age_for(&item),
        kind: kind.to_string(),
    }
}

fn job_summary(item: Job, kind: &'static str) -> ResourceSummary {
    let status = item.status.as_ref();
    let status_text = if status.and_then(|status| status.succeeded).unwrap_or(0) > 0 {
        "Complete"
    } else if status.and_then(|status| status.failed).unwrap_or(0) > 0 {
        "Failed"
    } else {
        "Running"
    };

    ResourceSummary {
        name: item.name_any(),
        namespace: item.namespace(),
        ready: None,
        status: status_text.to_string(),
        age: age_for(&item),
        kind: kind.to_string(),
    }
}

fn cron_job_summary(item: CronJob, kind: &'static str) -> ResourceSummary {
    ResourceSummary {
        name: item.name_any(),
        namespace: item.namespace(),
        ready: None,
        status: "Active".to_string(),
        age: age_for(&item),
        kind: kind.to_string(),
    }
}

fn pvc_summary(item: PersistentVolumeClaim, kind: &'static str) -> ResourceSummary {
    let status = item
        .status
        .as_ref()
        .and_then(|status| status.phase.clone())
        .unwrap_or_else(|| "Unknown".to_string());

    ResourceSummary {
        name: item.name_any(),
        namespace: item.namespace(),
        ready: None,
        status,
        age: age_for(&item),
        kind: kind.to_string(),
    }
}

fn simple_active_summary<K>(item: K, kind: &'static str) -> ResourceSummary
where
    K: ResourceExt,
{
    ResourceSummary {
        name: item.name_any(),
        namespace: item.namespace(),
        ready: None,
        status: "Active".to_string(),
        age: age_for(&item),
        kind: kind.to_string(),
    }
}

fn age_for<K>(item: &K) -> Option<String>
where
    K: ResourceExt,
{
    item.creation_timestamp()
        .as_ref()
        .map(|created| age(created.0.timestamp()))
}

fn age(created_epoch_seconds: i64) -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or(created_epoch_seconds);
    let seconds = now.saturating_sub(created_epoch_seconds);

    let (amount, suffix) = if seconds < 120 {
        (seconds.max(1), "s")
    } else if seconds < 7_200 {
        (seconds / 60, "m")
    } else if seconds < 172_800 {
        (seconds / 3_600, "h")
    } else {
        (seconds / 86_400, "d")
    };

    format!("{}{}", amount, suffix)
}

fn read_config_error(error: impl std::fmt::Display) -> String {
    format!(
        "Unable to read kubeconfig. Make sure ~/.kube/config exists and contains at least one context. Details: {}",
        error
    )
}

fn kube_error(error: kube::Error) -> String {
    format!("Kubernetes API request failed: {}", error)
}

#[tauri::command]
fn open_release_url(url: String) -> Result<(), String> {
    if !url.starts_with("https://github.com/") {
        return Err("Invalid URL".to_string());
    }
    #[cfg(target_os = "macos")]
    Command::new("open")
        .arg(&url)
        .spawn()
        .map_err(|e| e.to_string())?;
    #[cfg(target_os = "linux")]
    Command::new("xdg-open")
        .arg(&url)
        .spawn()
        .map_err(|e| e.to_string())?;
    #[cfg(target_os = "windows")]
    Command::new("cmd")
        .args(["/C", "start", "", &url])
        .spawn()
        .map_err(|e| e.to_string())?;
    Ok(())
}

pub fn run() {
    tauri::Builder::default()
        .plugin(tauri_plugin_updater::Builder::new().build())
        .plugin(tauri_plugin_process::init())
        .manage(LogStreams::default())
        .manage(PortForwards::default())
        .manage(ExecSessions::default())
        .invoke_handler(tauri::generate_handler![
            check_context_connection,
            get_custom_resource_details,
            get_custom_resource_yaml,
            get_workload_details,
            get_workload_yaml,
            list_crds,
            list_custom_resources,
            list_workload_events,
            list_contexts,
            list_namespaces,
            list_nodes,
            list_node_pod_stats,
            list_resources,
            get_node_workloads,
            start_workload_log_stream,
            stop_log_stream,
            create_job_from_cronjob,
            start_port_forward,
            start_service_port_forward,
            stop_port_forward,
            list_port_forwards,
            start_exec_session,
            send_exec_input,
            resize_exec,
            stop_exec_session,
            list_exec_sessions,
            open_release_url,
        ])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}
