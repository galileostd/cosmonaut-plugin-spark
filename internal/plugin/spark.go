// Package plugin implements the Cosmonaut plugin for Apache Spark.
package plugin

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/galileostd/cosmonaut-plugin-spark/internal/client"
	pluginv1 "github.com/galileostd/cosmonaut-sdk/go/plugin/v1"
	sdkserver "github.com/galileostd/cosmonaut-sdk/go/server"
)

// Plugin implements the Cosmonaut PluginService for Apache Spark.
type Plugin struct {
	sdkserver.UnimplementedPlugin

	mu  sync.Once
	k8s *client.Client
	err error
}

// New creates a new Spark plugin instance.
func New() *Plugin {
	return &Plugin{}
}

// k8sClient returns the K8s client, initializing it once.
func (p *Plugin) k8sClient() (*client.Client, error) {
	p.mu.Do(func() {
		p.k8s, p.err = client.New()
	})
	return p.k8s, p.err
}

// Describe returns static metadata about this plugin.
func (p *Plugin) Describe(_ context.Context, _ *pluginv1.DescribeRequest) (*pluginv1.DescribeResponse, error) {
	return &pluginv1.DescribeResponse{
		PluginName:    "spark",
		DisplayName:   "Apache Spark",
		Version:       "v0.1.0",
		Description:   "Distributed batch and streaming processing via Spark Operator. Manages SparkApplication CRDs.",
		PluginType:    pluginv1.PluginType_PLUGIN_TYPE_PROCESSING,
		ExecutionType: pluginv1.ExecutionType_EXECUTION_TYPE_WORKLOAD,
		WorkloadType:  pluginv1.WorkloadType_WORKLOAD_TYPE_BATCH,
		Capabilities: []*pluginv1.Capability{
			{Type: "submit-job", Description: "Submit a SparkApplication to the cluster."},
			{Type: "list-jobs", Description: "List all SparkApplications."},
			{Type: "kill-job", Description: "Delete a SparkApplication and stop the job."},
			{Type: "get-logs", Description: "Fetch logs from the Spark driver pod."},
		},
	}, nil
}

// HealthCheck verifies the Spark Operator is installed and the CRD is available.
func (p *Plugin) HealthCheck(ctx context.Context, req *pluginv1.HealthCheckRequest) (*pluginv1.HealthCheckResponse, error) {
	k8s, err := p.k8sClient()
	if err != nil {
		return &pluginv1.HealthCheckResponse{
			State:   pluginv1.HealthState_HEALTH_STATE_UNHEALTHY,
			Message: fmt.Sprintf("failed to initialize K8s client: %v", err),
		}, nil
	}

	if err := k8s.IsOperatorHealthy(ctx); err != nil {
		return &pluginv1.HealthCheckResponse{
			State:   pluginv1.HealthState_HEALTH_STATE_UNHEALTHY,
			Message: err.Error(),
		}, nil
	}

	namespace := ""
	if req.Component != nil {
		namespace = req.Component.Config["namespace"]
	}

	jobs, err := k8s.List(ctx, namespace)
	if err != nil {
		return &pluginv1.HealthCheckResponse{
			State:   pluginv1.HealthState_HEALTH_STATE_DEGRADED,
			Message: fmt.Sprintf("Spark Operator reachable but listing jobs failed: %v", err),
		}, nil
	}

	running := 0
	for _, j := range jobs {
		if j.State == "RUNNING" {
			running++
		}
	}

	return &pluginv1.HealthCheckResponse{
		State:   pluginv1.HealthState_HEALTH_STATE_HEALTHY,
		Message: fmt.Sprintf("Spark Operator is healthy (%d running jobs)", running),
		Details: map[string]string{
			"running_jobs": fmt.Sprintf("%d", running),
			"total_jobs":   fmt.Sprintf("%d", len(jobs)),
		},
	}, nil
}

// Execute submits work to the Spark cluster.
// Supported actions: submit-job, kill-job
func (p *Plugin) Execute(ctx context.Context, req *pluginv1.ExecuteRequest) (*pluginv1.ExecuteResponse, error) {
	if req.Component == nil {
		return nil, fmt.Errorf("component is required")
	}

	switch req.Action {
	case "submit-job":
		return p.submitJob(ctx, req)
	case "kill-job":
		return p.killJob(ctx, req)
	default:
		return &pluginv1.ExecuteResponse{
			State:   pluginv1.JobState_JOB_STATE_FAILED,
			Message: fmt.Sprintf("unsupported action: %s", req.Action),
		}, nil
	}
}

// GetJob returns the current state of a SparkApplication.
func (p *Plugin) GetJob(ctx context.Context, req *pluginv1.GetJobRequest) (*pluginv1.GetJobResponse, error) {
	if req.Component == nil {
		return nil, fmt.Errorf("component is required")
	}

	k8s, err := p.k8sClient()
	if err != nil {
		return nil, err
	}

	namespace := resolveNamespace(req.Component.Config)

	status, err := k8s.Get(ctx, namespace, req.JobId)
	if err != nil {
		slog.Warn("GetJob failed",
			"namespace", namespace,
			"job_id", req.JobId,
			"err", err,
		)
		return nil, fmt.Errorf("getting job %s/%s: %w", namespace, req.JobId, err)
	}

	details := map[string]string{
		"state":     status.State,
		"namespace": status.Namespace,
		"app_id":    status.AppID,
	}
	for k, v := range status.DriverInfo {
		details["driver_"+k] = v
	}

	return &pluginv1.GetJobResponse{
		JobId:    status.Name,
		JobName:  extractJobName(status),
		JobGroup: status.Labels["cosmonaut.galileostd.io/job-group"],
		State:    sparkStateToJobState(status.State),
		Message:  status.State,
		Details:  details,
	}, nil
}

// ListJobs returns all SparkApplications.
func (p *Plugin) ListJobs(ctx context.Context, req *pluginv1.ListJobsRequest) (*pluginv1.ListJobsResponse, error) {
	if req.Component == nil {
		return nil, fmt.Errorf("component is required")
	}

	k8s, err := p.k8sClient()
	if err != nil {
		return nil, err
	}

	namespace := resolveNamespace(req.Component.Config)
	statuses, err := k8s.List(ctx, namespace)
	if err != nil {
		return nil, fmt.Errorf("listing SparkApplications: %w", err)
	}

	jobs := make([]*pluginv1.GetJobResponse, 0, len(statuses))
	for _, s := range statuses {
		jobName := extractJobName(s)
		jobGroup := s.Labels["cosmonaut.galileostd.io/job-group"]

		if req.JobName != "" && jobName != req.JobName {
			continue
		}
		if req.JobGroup != "" && jobGroup != req.JobGroup {
			continue
		}
		if req.StateFilter != pluginv1.JobState_JOB_STATE_UNSPECIFIED &&
			sparkStateToJobState(s.State) != req.StateFilter {
			continue
		}

		jobs = append(jobs, &pluginv1.GetJobResponse{
			JobId:    s.Name,
			JobName:  jobName,
			JobGroup: jobGroup,
			State:    sparkStateToJobState(s.State),
			Message:  s.State,
			Details: map[string]string{
				"namespace": s.Namespace,
				"app_id":    s.AppID,
			},
		})
	}

	return &pluginv1.ListJobsResponse{
		Jobs:  jobs,
		Total: int32(len(jobs)),
	}, nil
}

// CancelJob deletes a SparkApplication, stopping the job.
func (p *Plugin) CancelJob(ctx context.Context, req *pluginv1.CancelJobRequest) (*pluginv1.CancelJobResponse, error) {
	if req.Component == nil {
		return nil, fmt.Errorf("component is required")
	}

	k8s, err := p.k8sClient()
	if err != nil {
		return nil, err
	}

	namespace := resolveNamespace(req.Component.Config)

	if err := k8s.Delete(ctx, namespace, req.JobId); err != nil {
		return &pluginv1.CancelJobResponse{
			Canceled: false,
			Message:  err.Error(),
		}, nil
	}

	return &pluginv1.CancelJobResponse{
		Canceled: true,
		Message:  fmt.Sprintf("SparkApplication %s/%s deleted", namespace, req.JobId),
	}, nil
}

// GetLogs returns logs. With an empty JobId, it returns the Spark Operator
// service logs. With a JobId, it returns that job's driver pod logs.
func (p *Plugin) GetLogs(ctx context.Context, req *pluginv1.GetLogsRequest) (*pluginv1.GetLogsResponse, error) {
	if req.Component == nil {
		return nil, fmt.Errorf("component is required")
	}

	k8s, err := p.k8sClient()
	if err != nil {
		return nil, err
	}

	namespace := resolveNamespace(req.Component.Config)

	var lines []string

	if req.JobId == "" {
		lines, err = k8s.GetServiceLogs(ctx, namespace, int64(req.TailLines))
	} else {
		lines, err = k8s.GetDriverLogs(ctx, namespace, req.JobId, int64(req.TailLines))
	}
	if err != nil {
		return nil, err
	}

	return &pluginv1.GetLogsResponse{Lines: lines}, nil
}

// GetManifest returns the installation manifest for the Spark plugin.
func (p *Plugin) GetManifest(_ context.Context, _ *pluginv1.GetManifestRequest) (*pluginv1.GetManifestResponse, error) {
	return &pluginv1.GetManifestResponse{
		Manifest: &pluginv1.PluginManifest{
			PluginChart: &pluginv1.HelmChart{
				RepoUrl:   "https://cosmonaut.galileostd.io/charts",
				RepoName:  "cosmonaut",
				ChartName: "cosmonaut/cosmonaut-plugin-spark",
				Version:   "0.1.0",
			},
			Dependencies: []*pluginv1.Dependency{
				{
					Name:        "spark-operator",
					DisplayName: "Spark Operator",
					Description: "Kubernetes operator for Apache Spark. Manages SparkApplication CRDs. " +
						"You can point to an existing operator or let Cosmonaut install one.",
					Required:    true,
					Installable: true,
					Chart: &pluginv1.HelmChart{
						RepoUrl:   "https://kubeflow.github.io/spark-operator",
						RepoName:  "spark-operator",
						ChartName: "spark-operator/spark-operator",
						Version:   "2.0.0",
						ValuesTemplate: `controller:
  replicas: 1
  resources:
    requests:
      cpu: 100m
      memory: 128Mi
webhook:
  enable: true
`,
					},
				},
			},
			Params: []*pluginv1.ManifestParam{
				{
					Name:         "namespace",
					DisplayName:  "Jobs namespace",
					Description:  "Kubernetes namespace where SparkApplication objects will be created.",
					DefaultValue: "spark-jobs",
					Required:     true,
				},
				{
					Name:         "service_account",
					DisplayName:  "Spark service account",
					Description:  "Service account used by Spark driver and executor pods.",
					DefaultValue: "spark",
					Required:     true,
				},
			},
			ComponentTemplate: `apiVersion: cosmonaut.galileostd.io/v1
kind: CosmoComponent
metadata:
  name: spark
  namespace: cosmonaut
spec:
  plugin: spark
  type: processing
  endpoint: ""
  healthCheckIntervalSeconds: 60
  config:
    namespace: "{{ .namespace }}"
    service_account: "{{ .service_account }}"
`,
		},
	}, nil
}

// ── private helpers ────────────────────────────────────────────────────────────

func (p *Plugin) submitJob(ctx context.Context, req *pluginv1.ExecuteRequest) (*pluginv1.ExecuteResponse, error) {
	k8s, err := p.k8sClient()
	if err != nil {
		return nil, err
	}

	name := req.Payload["name"]
	if name == "" {
		return &pluginv1.ExecuteResponse{
			State:   pluginv1.JobState_JOB_STATE_FAILED,
			Message: "missing required payload field: name",
		}, nil
	}

	image := req.Payload["image"]
	if image == "" {
		return &pluginv1.ExecuteResponse{
			State:   pluginv1.JobState_JOB_STATE_FAILED,
			Message: "missing required payload field: image",
		}, nil
	}

	mainFile := req.Payload["main_file"]
	if mainFile == "" {
		return &pluginv1.ExecuteResponse{
			State:   pluginv1.JobState_JOB_STATE_FAILED,
			Message: "missing required payload field: main_file",
		}, nil
	}

	namespace := resolveNamespace(req.Component.Config)

	serviceAccount := req.Component.Config["service_account"]
	if serviceAccount == "" {
		serviceAccount = req.Payload["service_account"]
	}
	if serviceAccount == "" {
		serviceAccount = "spark"
	}

	spec := client.SparkApplicationSpec{
		Name:           name,
		Namespace:      namespace,
		Image:          image,
		MainClass:      req.Payload["main_class"],
		MainFile:       mainFile,
		Type:           req.Payload["type"],
		SparkVersion:   req.Payload["spark_version"],
		ServiceAccount: serviceAccount,
	}

	if err := k8s.Submit(ctx, spec); err != nil {
		slog.Error("failed to submit SparkApplication",
			"name", name,
			"namespace", namespace,
			"err", err,
		)
		return &pluginv1.ExecuteResponse{
			State:   pluginv1.JobState_JOB_STATE_FAILED,
			Message: fmt.Sprintf("failed to submit SparkApplication: %v", err),
		}, nil
	}

	slog.Info("SparkApplication submitted",
		"name", name,
		"namespace", namespace,
	)

	return &pluginv1.ExecuteResponse{
		JobId:   name,
		State:   pluginv1.JobState_JOB_STATE_PENDING,
		Message: fmt.Sprintf("SparkApplication %s/%s submitted", namespace, name),
		Result: map[string]string{
			"name":      name,
			"namespace": namespace,
		},
	}, nil
}

func (p *Plugin) killJob(ctx context.Context, req *pluginv1.ExecuteRequest) (*pluginv1.ExecuteResponse, error) {
	jobID := req.Payload["job_id"]
	if jobID == "" {
		return &pluginv1.ExecuteResponse{
			State:   pluginv1.JobState_JOB_STATE_FAILED,
			Message: "missing required payload field: job_id",
		}, nil
	}

	k8s, err := p.k8sClient()
	if err != nil {
		return nil, err
	}

	namespace := resolveNamespace(req.Component.Config)

	if err := k8s.Delete(ctx, namespace, jobID); err != nil {
		return &pluginv1.ExecuteResponse{
			State:   pluginv1.JobState_JOB_STATE_FAILED,
			Message: err.Error(),
		}, nil
	}

	return &pluginv1.ExecuteResponse{
		JobId:   jobID,
		State:   pluginv1.JobState_JOB_STATE_CANCELED,
		Message: fmt.Sprintf("SparkApplication %s deleted", jobID),
	}, nil
}

// resolveNamespace extracts the target namespace from component config.
// Falls back to "default" when empty to keep behavior consistent across
// ListJobs, GetJob, CancelJob, GetLogs, submitJob and killJob.
func resolveNamespace(config map[string]string) string {
	ns := config["namespace"]
	if ns == "" {
		ns = "default"
	}
	return ns
}

// sparkStateToJobState maps Spark Operator application states to Cosmonaut job states.
func sparkStateToJobState(state string) pluginv1.JobState {
	switch state {
	case "SUBMITTED", "PENDING_RERUN":
		return pluginv1.JobState_JOB_STATE_PENDING
	case "RUNNING":
		return pluginv1.JobState_JOB_STATE_RUNNING
	case "COMPLETED":
		return pluginv1.JobState_JOB_STATE_SUCCEEDED
	case "FAILED", "SUBMISSION_FAILED", "FAILING":
		return pluginv1.JobState_JOB_STATE_FAILED
	case "INVALIDATING", "SUCCEEDING":
		return pluginv1.JobState_JOB_STATE_RUNNING
	default:
		return pluginv1.JobState_JOB_STATE_UNKNOWN
	}
}

// extractJobName derives the logical job name from a SparkApplication.
// Uses the label cosmonaut.galileostd.io/job-name if present.
// Falls back to the CRD name.
func extractJobName(s *client.SparkApplicationStatus) string {
	if s.Labels != nil {
		if name, ok := s.Labels["cosmonaut.galileostd.io/job-name"]; ok && name != "" {
			return name
		}
	}
	if s.Name != "" {
		return s.Name
	}
	return "unnamed"
}
