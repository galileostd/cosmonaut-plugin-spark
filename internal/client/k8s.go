// Package client implements a Kubernetes client for SparkApplication CRDs.
// It talks directly to the K8s API server — no HTTP API, no Spark Operator REST.
// The Spark Operator watches SparkApplication objects and manages pods.
package client

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// Client is a K8s client for managing SparkApplication CRDs.
type Client struct {
	dynamic   dynamic.Interface
	clientset *kubernetes.Clientset
	discovery discovery.DiscoveryInterface
	gvr       *schema.GroupVersionResource // resolved GVR after discovery
}

// New creates a new Spark K8s client using in-cluster config.
func New() (*Client, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf("getting in-cluster config: %w", err)
	}

	dynamicClient, err := dynamic.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("creating dynamic client: %w", err)
	}

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("creating clientset: %w", err)
	}

	discoveryClient, err := discovery.NewDiscoveryClientForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("creating discovery client: %w", err)
	}

	return &Client{
		dynamic:   dynamicClient,
		clientset: clientset,
		discovery: discoveryClient,
	}, nil
}

// resolveGVR discovers which version of the SparkApplication CRD is
// actually installed in the cluster. It caches the result.
func (c *Client) resolveGVR() (*schema.GroupVersionResource, error) {
	if c.gvr != nil {
		return c.gvr, nil
	}

	// Try versions in order of preference
	versions := []string{"v1beta2", "v1beta1", "v1"}
	var lastErr error

	for _, v := range versions {
		gv := fmt.Sprintf("sparkoperator.k8s.io/%s", v)
		apiResourceList, err := c.discovery.ServerResourcesForGroupVersion(gv)
		if err != nil {
			lastErr = err
			continue
		}
		// Find the sparkapplications resource
		for _, r := range apiResourceList.APIResources {
			if r.Name == "sparkapplications" {
				c.gvr = &schema.GroupVersionResource{
					Group:    "sparkoperator.k8s.io",
					Version:  v,
					Resource: "sparkapplications",
				}
				return c.gvr, nil
			}
		}
	}

	return nil, fmt.Errorf("Spark Operator CRD not found: no supported version (v1beta2, v1beta1, v1) registered: %w", lastErr)
}

// gvrOrDie returns the resolved GVR or panics (for internal use).
func (c *Client) gvrOrDie() *schema.GroupVersionResource {
	gvr, err := c.resolveGVR()
	if err != nil {
		panic(err)
	}
	return gvr
}

// SparkApplicationSpec defines the spec for a SparkApplication.
type SparkApplicationSpec struct {
	Name             string
	Namespace        string
	Image            string
	MainClass        string
	MainFile         string
	Type             string // Scala, Java, Python, R
	Mode             string // cluster
	SparkVersion     string
	ServiceAccount   string
	DriverCores      int32
	DriverMemory     string
	ExecutorCores    int32
	ExecutorMemory   string
	ExecutorReplicas int32
	SparkConf        map[string]string
	Args             []string
}

// Submit creates a SparkApplication CRD in the cluster.
// The Spark Operator picks it up and creates the driver + executor pods.
func (c *Client) Submit(ctx context.Context, spec SparkApplicationSpec) error {
	gvr := c.gvrOrDie()

	if spec.Namespace == "" {
		spec.Namespace = "default"
	}
	if spec.Type == "" {
		spec.Type = "Python"
	}
	if spec.Mode == "" {
		spec.Mode = "cluster"
	}
	if spec.SparkVersion == "" {
		spec.SparkVersion = "3.5.0"
	}
	if spec.ServiceAccount == "" {
		spec.ServiceAccount = "spark"
	}
	if spec.DriverCores == 0 {
		spec.DriverCores = 1
	}
	if spec.DriverMemory == "" {
		spec.DriverMemory = "1g"
	}
	if spec.ExecutorCores == 0 {
		spec.ExecutorCores = 1
	}
	if spec.ExecutorMemory == "" {
		spec.ExecutorMemory = "1g"
	}
	if spec.ExecutorReplicas == 0 {
		spec.ExecutorReplicas = 2
	}

	app := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": fmt.Sprintf("sparkoperator.k8s.io/%s", gvr.Version),
			"kind":       "SparkApplication",
			"metadata": map[string]interface{}{
				"name":      spec.Name,
				"namespace": spec.Namespace,
				"labels": map[string]interface{}{
					"app.kubernetes.io/managed-by": "cosmonaut",
				},
			},
			"spec": map[string]interface{}{
				"type":         spec.Type,
				"mode":         spec.Mode,
				"image":        spec.Image,
				"sparkVersion": spec.SparkVersion,
				"mainClass":    spec.MainClass,
				"mainApplicationFile": spec.MainFile,
				"arguments":    spec.Args,
				"sparkConf":    spec.SparkConf,
				"driver": map[string]interface{}{
					"cores":          spec.DriverCores,
					"memory":         spec.DriverMemory,
					"serviceAccount": spec.ServiceAccount,
				},
				"executor": map[string]interface{}{
					"cores":     spec.ExecutorCores,
					"memory":    spec.ExecutorMemory,
					"instances": spec.ExecutorReplicas,
				},
			},
		},
	}

	_, err := c.dynamic.Resource(*gvr).
		Namespace(spec.Namespace).
		Create(ctx, app, metav1.CreateOptions{})
	if err != nil {
		return fmt.Errorf("creating SparkApplication %s/%s: %w", spec.Namespace, spec.Name, err)
	}

	return nil
}

// SparkApplicationStatus holds the observed state of a SparkApplication.
type SparkApplicationStatus struct {
	Name               string
	Namespace          string
	State              string
	AppID              string
	SubmissionAttempts int64
	LastSubmissionTime string
	TerminationTime    string
	DriverInfo         map[string]string
	Labels             map[string]string

}

// Get returns the current status of a SparkApplication.
func (c *Client) Get(ctx context.Context, namespace, name string) (*SparkApplicationStatus, error) {
	gvr := c.gvrOrDie()

	obj, err := c.dynamic.Resource(*gvr).
		Namespace(namespace).
		Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		if errors.IsNotFound(err) {
			return nil, fmt.Errorf("SparkApplication %s/%s not found", namespace, name)
		}
		return nil, fmt.Errorf("getting SparkApplication %s/%s: %w", namespace, name, err)
	}

	return extractStatus(obj), nil
}

// List returns all SparkApplications in a namespace.
// Pass namespace="" to list across all namespaces.
func (c *Client) List(ctx context.Context, namespace string) ([]*SparkApplicationStatus, error) {
	gvr := c.gvrOrDie()

	var list *unstructured.UnstructuredList
	var err error

	if namespace == "" {
		list, err = c.dynamic.Resource(*gvr).
			List(ctx, metav1.ListOptions{})
	} else {
		list, err = c.dynamic.Resource(*gvr).
			Namespace(namespace).
			List(ctx, metav1.ListOptions{})
	}
	if err != nil {
		return nil, fmt.Errorf("listing SparkApplications: %w", err)
	}

	statuses := make([]*SparkApplicationStatus, len(list.Items))
	for i, item := range list.Items {
		statuses[i] = extractStatus(&item)
	}
	return statuses, nil
}

// Delete removes a SparkApplication from the cluster.
// This also stops the running job — the Spark Operator kills the pods.
func (c *Client) Delete(ctx context.Context, namespace, name string) error {
	gvr := c.gvrOrDie()

	err := c.dynamic.Resource(*gvr).
		Namespace(namespace).
		Delete(ctx, name, metav1.DeleteOptions{})
	if err != nil {
		if errors.IsNotFound(err) {
			return nil // already gone
		}
		return fmt.Errorf("deleting SparkApplication %s/%s: %w", namespace, name, err)
	}
	return nil
}

// GetDriverLogs returns logs from the Spark driver pod.
func (c *Client) GetDriverLogs(ctx context.Context, namespace, appName string, tailLines int64) ([]string, error) {
	// driver pod name follows the convention: {appName}-driver
	driverPodName := appName + "-driver"

	opts := &corev1.PodLogOptions{}
	if tailLines > 0 {
		opts.TailLines = &tailLines
	}

	req := c.clientset.CoreV1().
		Pods(namespace).
		GetLogs(driverPodName, opts)

	logs, err := req.DoRaw(ctx)
	if err != nil {
		return nil, fmt.Errorf("getting driver logs for %s/%s: %w", namespace, appName, err)
	}

	// split into lines
	var lines []string
	current := ""
	for _, b := range logs {
		if b == '\n' {
			if current != "" {
				lines = append(lines, current)
			}
			current = ""
		} else {
			current += string(b)
		}
	}
	if current != "" {
		lines = append(lines, current)
	}

	return lines, nil
}

// IsOperatorHealthy checks if the Spark Operator is installed and the CRD is available.
// It uses discovery to verify the CRD existence and then does a lightweight list.
func (c *Client) IsOperatorHealthy(ctx context.Context) error {
	gvr, err := c.resolveGVR()
	if err != nil {
		return fmt.Errorf("Spark Operator CRD not available: %w", err)
	}

	// Perform a lightweight list to verify the API is actually working
	_, err = c.dynamic.Resource(*gvr).List(ctx, metav1.ListOptions{Limit: 1})
	if err != nil {
		return fmt.Errorf("Spark Operator CRD available but list operation failed: %w", err)
	}
	return nil
}

// extractStatus pulls status fields from an unstructured SparkApplication.
func extractStatus(obj *unstructured.Unstructured) *SparkApplicationStatus {
	status := &SparkApplicationStatus{
		Name:       obj.GetName(),
		Namespace:  obj.GetNamespace(),
		DriverInfo: make(map[string]string),
	}

	s, found, _ := unstructured.NestedMap(obj.Object, "status")
	if !found {
		status.State = "UNKNOWN"
		return status
	}

	if state, ok := s["applicationState"].(map[string]interface{}); ok {
		if v, ok := state["state"].(string); ok {
			status.State = v
		}
	}

	if appID, ok := s["sparkApplicationId"].(string); ok {
		status.AppID = appID
	}

	if driverInfo, ok := s["driverInfo"].(map[string]interface{}); ok {
		for k, v := range driverInfo {
			if sv, ok := v.(string); ok {
				status.DriverInfo[k] = sv
			}
		}
	}

	status.Labels = obj.GetLabels()

	return status
}

// GetServiceLogs returns logs from the Spark Operator controller pod itself
// (the service this plugin manages), as opposed to a job's driver pod.
// It locates the operator pod by label selector within the given namespace.
func (c *Client) GetServiceLogs(ctx context.Context, namespace string, tailLines int64) ([]string, error) {
	if namespace == "" {
		namespace = "default"
	}

	// Spark Operator controller pods carry this label. We try a couple of
	// well-known selectors to be resilient across chart versions.
	selectors := []string{
		"app.kubernetes.io/name=spark-operator,app.kubernetes.io/component=controller",
		"app.kubernetes.io/name=spark-operator",
		"app.kubernetes.io/instance=spark-operator",
	}

	var podName string
	for _, sel := range selectors {
		pods, err := c.clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
			LabelSelector: sel,
			Limit:         1,
		})
		if err != nil {
			return nil, fmt.Errorf("listing spark-operator pods (selector %q): %w", sel, err)
		}
		if len(pods.Items) > 0 {
			podName = pods.Items[0].Name
			break
		}
	}

	if podName == "" {
		return nil, fmt.Errorf("no spark-operator controller pod found in namespace %q", namespace)
	}

	opts := &corev1.PodLogOptions{}
	if tailLines > 0 {
		opts.TailLines = &tailLines
	}

	raw, err := c.clientset.CoreV1().
		Pods(namespace).
		GetLogs(podName, opts).
		DoRaw(ctx)
	if err != nil {
		return nil, fmt.Errorf("getting logs for spark-operator pod %s/%s: %w", namespace, podName, err)
	}

	return splitLines(raw), nil
}

// splitLines converts a raw log byte buffer into individual lines.
func splitLines(raw []byte) []string {
	var lines []string
	current := ""
	for _, b := range raw {
		if b == '\n' {
			if current != "" {
				lines = append(lines, current)
			}
			current = ""
		} else {
			current += string(b)
		}
	}
	if current != "" {
		lines = append(lines, current)
	}
	return lines
}