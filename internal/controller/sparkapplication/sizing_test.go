package sparkapplication

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
)

func TestSizingStatusForRecommendsWithoutApplying(t *testing.T) {
	coreRequest := "1500m"
	driverMemory := "512m"
	executorMemory := "1g"
	app := &v1beta2.SparkApplication{
		Spec: v1beta2.SparkApplicationSpec{
			Type: v1beta2.SparkApplicationTypeScala,
			Driver: v1beta2.DriverSpec{
				SparkPodSpec: v1beta2.SparkPodSpec{Memory: &driverMemory},
			},
			Executor: v1beta2.ExecutorSpec{
				SparkPodSpec: v1beta2.SparkPodSpec{Memory: &executorMemory},
			},
			Sizing: &v1beta2.SparkApplicationSizingSpec{
				Mode:      v1beta2.SparkApplicationSizingModeRecommend,
				Signature: "daily-etl",
				Recommendation: &v1beta2.SparkApplicationSizingRecommendation{
					Driver: &v1beta2.SparkPodSizingRecommendation{PodMemory: "1Gi"},
					Executor: &v1beta2.SparkPodSizingRecommendation{
						PodMemory:   "2Gi",
						CoreRequest: &coreRequest,
					},
				},
			},
		},
	}

	status, err := sizingStatusFor(app)

	require.NoError(t, err)
	require.NotNil(t, status)
	require.Equal(t, "daily-etl", status.Signature)
	require.Equal(t, "640m", status.Recommended.Driver.Memory)
	require.Equal(t, "384m", status.Recommended.Driver.MemoryOverhead)
	require.Equal(t, "1664m", status.Recommended.Executor.Memory)
	require.Equal(t, "384m", status.Recommended.Executor.MemoryOverhead)
	require.Equal(t, &coreRequest, status.Recommended.Executor.CoreRequest)
	require.Equal(t, "512m", *app.Spec.Driver.Memory)
	require.Equal(t, "1g", *app.Spec.Executor.Memory)
}

func TestSizingStatusForRejectsInvalidMemoryOverheadFactor(t *testing.T) {
	factor := "not-a-number"
	app := &v1beta2.SparkApplication{
		Spec: v1beta2.SparkApplicationSpec{
			Sizing: &v1beta2.SparkApplicationSizingSpec{
				Mode: v1beta2.SparkApplicationSizingModeRecommend,
				Recommendation: &v1beta2.SparkApplicationSizingRecommendation{
					Driver: &v1beta2.SparkPodSizingRecommendation{PodMemory: "1Gi"},
				},
			},
			MemoryOverheadFactor: &factor,
		},
	}

	_, err := sizingStatusFor(app)

	require.ErrorContains(t, err, "invalid memory overhead factor")
}

func TestSizingStatusForUsesConfiguredMemoryOverheadFactor(t *testing.T) {
	factor := "0.5"
	app := &v1beta2.SparkApplication{
		Spec: v1beta2.SparkApplicationSpec{
			Type:                 v1beta2.SparkApplicationTypeScala,
			MemoryOverheadFactor: &factor,
			Sizing: &v1beta2.SparkApplicationSizingSpec{
				Mode: v1beta2.SparkApplicationSizingModeRecommend,
				Recommendation: &v1beta2.SparkApplicationSizingRecommendation{
					Driver: &v1beta2.SparkPodSizingRecommendation{PodMemory: "2Gi"},
				},
			},
		},
	}

	status, err := sizingStatusFor(app)

	require.NoError(t, err)
	require.Equal(t, "1365m", status.Recommended.Driver.Memory)
	require.Equal(t, "683m", status.Recommended.Driver.MemoryOverhead)
}
