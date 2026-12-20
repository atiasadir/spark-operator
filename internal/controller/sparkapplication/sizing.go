package sparkapplication

import (
	"fmt"
	"math"
	"strconv"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
)

const bytesPerMiB = 1024 * 1024

func sizingStatusFor(app *v1beta2.SparkApplication) (*v1beta2.SparkApplicationSizingStatus, error) {
	sizing := app.Spec.Sizing
	if sizing == nil || sizing.Mode != v1beta2.SparkApplicationSizingModeRecommend || sizing.Recommendation == nil {
		return nil, nil
	}
	if sizing.Recommendation.Driver == nil && sizing.Recommendation.Executor == nil {
		return nil, fmt.Errorf("recommendation must include a driver or executor")
	}

	factor := 0.1
	if app.Spec.Type == v1beta2.SparkApplicationTypePython || app.Spec.Type == v1beta2.SparkApplicationTypeR {
		factor = 0.4
	}
	if app.Spec.MemoryOverheadFactor != nil {
		parsedFactor, err := strconv.ParseFloat(*app.Spec.MemoryOverheadFactor, 64)
		if err != nil || math.IsNaN(parsedFactor) || math.IsInf(parsedFactor, 0) || parsedFactor < 0 {
			return nil, fmt.Errorf("invalid memory overhead factor %q", *app.Spec.MemoryOverheadFactor)
		}
		factor = parsedFactor
	}

	driver, err := translatePodSizing(sizing.Recommendation.Driver, factor)
	if err != nil {
		return nil, fmt.Errorf("translate driver sizing recommendation: %w", err)
	}
	executor, err := translatePodSizing(sizing.Recommendation.Executor, factor)
	if err != nil {
		return nil, fmt.Errorf("translate executor sizing recommendation: %w", err)
	}

	return &v1beta2.SparkApplicationSizingStatus{
		Mode:      sizing.Mode,
		Signature: sizing.Signature,
		Recommended: &v1beta2.SparkApplicationSizingResources{
			Driver:   driver,
			Executor: executor,
		},
	}, nil
}

func translatePodSizing(recommendation *v1beta2.SparkPodSizingRecommendation, factor float64) (*v1beta2.SparkPodSizingResources, error) {
	if recommendation == nil {
		return nil, nil
	}

	result := &v1beta2.SparkPodSizingResources{}
	if recommendation.CoreRequest != nil {
		coreRequest := *recommendation.CoreRequest
		result.CoreRequest = &coreRequest
	}
	if recommendation.PodMemory != "" {
		podMemory, err := resource.ParseQuantity(recommendation.PodMemory)
		if err != nil {
			return nil, fmt.Errorf("parse pod memory %q: %w", recommendation.PodMemory, err)
		}
		if podMemory.Sign() <= 0 {
			return nil, fmt.Errorf("pod memory %q must be positive", recommendation.PodMemory)
		}
		podMemoryMiB := int64(math.Ceil(float64(podMemory.Value()) / bytesPerMiB))
		heapMiB := int64(math.Floor(float64(podMemoryMiB) / (1 + factor)))
		overheadMiB := podMemoryMiB - heapMiB
		if overheadMiB < 384 {
			overheadMiB = 384
			heapMiB = podMemoryMiB - overheadMiB
		}
		if heapMiB <= 0 {
			return nil, fmt.Errorf("pod memory %q is too small to split into heap and overhead", recommendation.PodMemory)
		}
		result.Memory = fmt.Sprintf("%dm", heapMiB)
		result.MemoryOverhead = fmt.Sprintf("%dm", overheadMiB)
	}
	if recommendation.CoreRequest != nil {
		cpu, err := resource.ParseQuantity(*recommendation.CoreRequest)
		if err != nil {
			return nil, fmt.Errorf("parse CPU request %q: %w", *recommendation.CoreRequest, err)
		}
		if cpu.Sign() <= 0 {
			return nil, fmt.Errorf("CPU request %q must be positive", *recommendation.CoreRequest)
		}
	}
	if result.Memory == "" && result.CoreRequest == nil {
		return nil, fmt.Errorf("recommendation must include podMemory or coreRequest")
	}
	return result, nil
}
