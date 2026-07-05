// Package client implements a Kubernetes client for SparkApplication CRDs.
// It talks directly to the K8s API server — no HTTP API, no Spark Operator REST.
// The Spark Operator watches SparkApplication objects and manages pods.
package client

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"strings"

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

// wellKnownOperatorSelectors are label selectors used to find the Spark Operator
// controller pod across different Helm chart versions.
var wellKnownOperatorSelectors = []string{
	"app.kubernetes.io/name=spark-operator,app.kubernetes.io/component=controller",
	"app.kubernetes.io/name=spark-operator",
	"app.kubernetes.io/instance=spark-operator",
}

// preferredVersions lists CRD versions in order of preference.
var preferredVersions = []string{"v1beta2", "v1beta1", "v1"}

// Client is a K8s client for managing SparkApplication CRDs.
type Client struct {
	dynamic   dynamic.Interface
	clientset kubernetes.Interface
	discovery discovery.DiscoveryInterface
	gvr       *schema.GroupVersionResource // cached after first discovery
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
// actually installed in the cluster. The result is cached.
func (c *Client) resolveGVR() (*schema.GroupVersionResource, error) {
	if c.gvr != nil {
		return c.gvr, nil
	}

	var lastErr error
	for _, v := range preferredVersions {
		gv := fmt.Sprintf("sparkoperator.k8s.io/%s", v)
		apiResourceList, err := c.discovery.ServerResourcesForGroupVersion(gv)
		if err != nil {
			lastErr = err
			continue
		}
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

	return nil, fmt.Errorf("Spark Operator CRD not found: no supported version %v registered: %w",
		preferredVersions, lastErr)
}

// SparkApplicationSpec defines the spec for a SparkApplication.
type SparkApplicationSpec struct {
	Name             string
	Namespace        string
	Image            string
	MainClass        string
	MainFile         string
	Type             string // Scala, Java, Python, R
	Mode             string // cluster, client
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

// setDefaults fills in zero values with sensible defaults.
func (s *SparkApplicationSpec) setDefaults() {
	if s.Namespace == "" {
		s.Namespace = "default"
	}
	if s.Type == "" {
		s.Type = "Python"
	}
	if s.Mode == "" {
		s.Mode = "cluster"
	}
	if s.SparkVersion == "" {
		s.SparkVersion = "3.5.0"
	}
	if s.ServiceAccount == "" {
		s.ServiceAccount = "spark"
	}
	if s.DriverCores == 0 {
		s.DriverCores = 1
	}
	if s.DriverMemory == "" {
		s.DriverMemory = "1g"
	}
	if s.ExecutorCores == 0 {
		s.ExecutorCores = 1
	}
	if s.ExecutorMemory == "" {
		s.ExecutorMemory = "1g"
	}
	if s.ExecutorReplicas == 0 {
		s.ExecutorReplicas = 2
	}
}

// toUnstructured converts the spec into an unstructured SparkApplication object.
func (s *SparkApplicationSpec) toUnstructured(gvr *schema.GroupVersionResource) *unstructured.Unstructured {
	return &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": fmt.Sprintf("sparkoperator.k8s.io/%s", gvr.Version),
			"kind":       "SparkApplication",
			"metadata": map[string]interface{}{
				"name":      s.Name,
				"namespace": s.Namespace,
				"labels": map[string]interface{}{
					"app.kubernetes.io/managed-by": "cosmonaut",
				},
			},
			"spec": map[string]interface{}{
				"type":                s.Type,
				"mode":                s.Mode,
				"image":               s.Image,
				"sparkVersion":        s.SparkVersion,
				"mainClass":           s.MainClass,
				"mainApplicationFile": s.MainFile,
				"arguments":           s.Args,
				"sparkConf":           s.SparkConf,
				"driver": map[string]interface{}{
					"cores":          s.DriverCores,
					"memory":         s.DriverMemory,
					"serviceAccount": s.ServiceAccount,
				},
				"executor": map[string]interface{}{
					"cores":     s.ExecutorCores,
					"memory":    s.ExecutorMemory,
					"instances": s.ExecutorReplicas,
				},
			},
		},
	}
}

// Submit creates a SparkApplication CRD in the cluster.
// The Spark Operator picks it up and creates the driver + executor pods.
func (c *Client) Submit(ctx context.Context, spec SparkApplicationSpec) error {
	gvr, err := c.resolveGVR()
	if err != nil {
		return err
	}

	spec.setDefaults()

	app := spec.toUnstructured(gvr)
	_, err = c.dynamic.Resource(*gvr).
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
	gvr, err := c.resolveGVR()
	if err != nil {
		return nil, err
	}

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
	gvr, err := c.resolveGVR()
	if err != nil {
		return nil, err
	}

	var list *unstructured.UnstructuredList
	if namespace == "" {
		list, err = c.dynamic.Resource(*gvr).List(ctx, metav1.ListOptions{})
	} else {
		list, err = c.dynamic.Resource(*gvr).Namespace(namespace).List(ctx, metav1.ListOptions{})
	}
	if err != nil {
		return nil, fmt.Errorf("listing SparkApplications: %w", err)
	}

	statuses := make([]*SparkApplicationStatus, len(list.Items))
	for i := range list.Items {
		statuses[i] = extractStatus(&list.Items[i])
	}
	return statuses, nil
}

// Delete removes a SparkApplication from the cluster.
// This also stops the running job — the Spark Operator kills the pods.
func (c *Client) Delete(ctx context.Context, namespace, name string) error {
	gvr, err := c.resolveGVR()
	if err != nil {
		return err
	}

	err = c.dynamic.Resource(*gvr).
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
	driverPodName := appName + "-driver"

	opts := &corev1.PodLogOptions{}
	if tailLines > 0 {
		opts.TailLines = &tailLines
	}

	logs, err := c.clientset.CoreV1().
		Pods(namespace).
		GetLogs(driverPodName, opts).
		DoRaw(ctx)
	if err != nil {
		return nil, fmt.Errorf("getting driver logs for %s/%s: %w", namespace, appName, err)
	}

	return splitLines(logs), nil
}

// IsOperatorHealthy checks if the Spark Operator is installed and the CRD is available.
// It uses discovery to verify the CRD existence and then does a lightweight list.
func (c *Client) IsOperatorHealthy(ctx context.Context) error {
	gvr, err := c.resolveGVR()
	if err != nil {
		return fmt.Errorf("Spark Operator CRD not available: %w", err)
	}

	_, err = c.dynamic.Resource(*gvr).List(ctx, metav1.ListOptions{Limit: 1})
	if err != nil {
		return fmt.Errorf("Spark Operator CRD available but list operation failed: %w", err)
	}
	return nil
}

// GetServiceLogs returns logs from the Spark Operator controller pod itself
// (the service this plugin manages), as opposed to a job's driver pod.
// It locates the operator pod by label selector within the given namespace.
func (c *Client) GetServiceLogs(ctx context.Context, namespace string, tailLines int64) ([]string, error) {
	if namespace == "" {
		namespace = "default"
	}

	podName, err := c.findOperatorPod(ctx, namespace)
	if err != nil {
		return nil, err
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

// findOperatorPod locates the Spark Operator controller pod by trying
// well-known label selectors.
func (c *Client) findOperatorPod(ctx context.Context, namespace string) (string, error) {
	for _, sel := range wellKnownOperatorSelectors {
		pods, err := c.clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
			LabelSelector: sel,
			Limit:         1,
		})
		if err != nil {
			return "", fmt.Errorf("listing spark-operator pods (selector %q): %w", sel, err)
		}
		if len(pods.Items) > 0 {
			return pods.Items[0].Name, nil
		}
	}
	return "", fmt.Errorf("no spark-operator controller pod found in namespace %q", namespace)
}

// splitLines converts a raw log byte buffer into individual lines.
func splitLines(raw []byte) []string {
	var lines []string
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line != "" {
			lines = append(lines, line)
		}
	}
	return lines
}

// extractStatus pulls status fields from an unstructured SparkApplication.
func extractStatus(obj *unstructured.Unstructured) *SparkApplicationStatus {
	status := &SparkApplicationStatus{
		Name:       obj.GetName(),
		Namespace:  obj.GetNamespace(),
		DriverInfo: make(map[string]string),
		Labels:     obj.GetLabels(),
	}
	if status.Labels == nil {
		status.Labels = make(map[string]string)
	}

	s, found, _ := unstructured.NestedMap(obj.Object, "status")
	if !found {
		status.State = "UNKNOWN"
		return status
	}

	if appState, ok := s["applicationState"].(map[string]interface{}); ok {
		if v, ok := appState["state"].(string); ok {
			status.State = v
		}
	}
	if status.State == "" {
		status.State = "UNKNOWN"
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

	return status
}
