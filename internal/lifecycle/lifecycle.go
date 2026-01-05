package lifecycle

import (
	"context"
	"errors"
	"strings"

	"github.com/cloudnative-pg/cnpg-i-machinery/pkg/pluginhelper/decoder"
	"github.com/cloudnative-pg/cnpg-i-machinery/pkg/pluginhelper/object"
	"github.com/cloudnative-pg/cnpg-i/pkg/lifecycle"
	"github.com/cloudnative-pg/machinery/pkg/log"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/leonardoce/cnpg-i-skip-initdb/internal/utils"
)

const (
	// SkipInitdbAnnotation is the annotation key that controls whether to skip initdb
	SkipInitdbAnnotation = "cnpg.io/skip-initdb"
)

// Implementation is the implementation of the lifecycle handler
type Implementation struct {
	lifecycle.UnimplementedOperatorLifecycleServer
}

// GetCapabilities exposes the lifecycle capabilities
func (impl Implementation) GetCapabilities(
	_ context.Context,
	_ *lifecycle.OperatorLifecycleCapabilitiesRequest,
) (*lifecycle.OperatorLifecycleCapabilitiesResponse, error) {
	return &lifecycle.OperatorLifecycleCapabilitiesResponse{
		LifecycleCapabilities: []*lifecycle.OperatorLifecycleCapabilities{
			{
				Group: "batch",
				Kind:  "Job",
				OperationTypes: []*lifecycle.OperatorOperationType{
					{
						Type: lifecycle.OperatorOperationType_TYPE_CREATE,
					},
				},
			},
		},
	}, nil
}

// LifecycleHook is called when creating Kubernetes resources
func (impl Implementation) LifecycleHook(
	ctx context.Context,
	request *lifecycle.OperatorLifecycleRequest,
) (*lifecycle.OperatorLifecycleResponse, error) {
	kind, err := utils.GetKind(request.GetObjectDefinition())
	if err != nil {
		return nil, err
	}
	operation := request.GetOperationType().GetType().Enum()
	if operation == nil {
		return nil, errors.New("no operation set")
	}

	//nolint: gocritic
	switch kind {
	case "Job":
		switch *operation {
		case lifecycle.OperatorOperationType_TYPE_CREATE:
			return impl.reconcileJob(ctx, request)
		}
	}

	return &lifecycle.OperatorLifecycleResponse{}, nil
}

// reconcileJob intercepts Job creation and conditionally replaces initdb jobs with a no-op
func (impl Implementation) reconcileJob(
	ctx context.Context,
	request *lifecycle.OperatorLifecycleRequest,
) (*lifecycle.OperatorLifecycleResponse, error) {
	logger := log.FromContext(ctx).WithName("cnpg_i_skip_initdb")

	cluster, err := decoder.DecodeClusterLenient(request.GetClusterDefinition())
	if err != nil {
		return nil, err
	}

	var job batchv1.Job
	if err := decoder.DecodeObjectLenient(request.GetObjectDefinition(), &job); err != nil {
		return nil, err
	}

	// Check if this is an initdb job
	// CNPG 1.25+ uses job names ending in "-initdb" with cnpg.io/cluster label
	// Earlier versions used cnpg.io/jobRole=initdb label
	isInitdbJob := false

	// Check for old-style label (CNPG < 1.25)
	if job.Labels["cnpg.io/jobRole"] == "initdb" {
		isInitdbJob = true
	}

	// Check for new-style naming (CNPG 1.25+)
	if _, hasCnpgLabel := job.Labels["cnpg.io/cluster"]; hasCnpgLabel {
		if strings.HasSuffix(job.Name, "-initdb") {
			isInitdbJob = true
		}
	}

	if !isInitdbJob {
		logger.Debug("job is not an initdb job, skipping",
			"job", job.Name,
			"labels", job.Labels)
		return &lifecycle.OperatorLifecycleResponse{}, nil
	}

	// Check if the cluster has the skip-initdb annotation
	skipInitdb := false
	if cluster.Annotations != nil {
		if val, ok := cluster.Annotations[SkipInitdbAnnotation]; ok {
			skipInitdb = val == "true"
		}
	}

	if !skipInitdb {
		logger.Info("initdb job detected but skip-initdb annotation not set, allowing normal initdb",
			"job", job.Name,
			"cluster", cluster.Name,
			"annotation", SkipInitdbAnnotation)
		return &lifecycle.OperatorLifecycleResponse{}, nil
	}

	logger.Info("skip-initdb annotation set, replacing initdb job with no-op",
		"job", job.Name,
		"namespace", job.Namespace,
		"cluster", cluster.Name)

	// Replace the job container with a no-op
	// This causes CNPG to think initdb succeeded, allowing PostgreSQL
	// to start with existing data
	mutatedJob := job.DeepCopy()
	mutatedJob.Spec.Template.Spec.Containers = []corev1.Container{
		{
			Name:  "skip-initdb",
			Image: cluster.Status.Image,
			Command: []string{
				"/bin/bash",
				"-c",
				"echo '=== CNPG Skip-Initdb Plugin ===' && echo 'Skipping initdb - existing data will be reused' && echo '================================' && sleep 1",
			},
		},
	}

	patch, err := object.CreatePatch(mutatedJob, &job)
	if err != nil {
		return nil, err
	}

	logger.Info("generated patch for skip-initdb job",
		"job", job.Name,
		"patch", string(patch))

	return &lifecycle.OperatorLifecycleResponse{
		JsonPatch: patch,
	}, nil
}
