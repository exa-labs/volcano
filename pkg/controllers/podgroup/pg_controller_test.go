/*
Copyright 2019 The Volcano Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package podgroup

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	kubeclient "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	vcbatch "volcano.sh/apis/pkg/apis/batch/v1alpha1"
	scheduling "volcano.sh/apis/pkg/apis/scheduling/v1beta1"
	topologyv1alpha1 "volcano.sh/apis/pkg/apis/topology/v1alpha1"
	vcclient "volcano.sh/apis/pkg/client/clientset/versioned/fake"
	informerfactory "volcano.sh/apis/pkg/client/informers/externalversions"
	"volcano.sh/volcano/pkg/controllers/framework"
	controllerutil "volcano.sh/volcano/pkg/controllers/util"
	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/util"
)

func newFakeController() *pgcontroller {
	kubeClient := kubeclient.NewSimpleClientset()
	vcClient := vcclient.NewSimpleClientset()
	sharedInformers := informers.NewSharedInformerFactory(kubeClient, 0)
	vcSharedInformers := informerfactory.NewSharedInformerFactory(vcClient, 0)

	controller := &pgcontroller{}
	opt := &framework.ControllerOption{
		KubeClient:              kubeClient,
		VolcanoClient:           vcClient,
		SharedInformerFactory:   sharedInformers,
		VCSharedInformerFactory: vcSharedInformers,
		SchedulerNames:          []string{"volcano"},
		InheritOwnerAnnotations: true,
	}

	controller.Initialize(opt)

	return controller
}

func TestAddPodGroup(t *testing.T) {
	namespace := "test"
	isController := true
	blockOwnerDeletion := true
	replicas := int32(2)
	gpuKey := v1.ResourceName("nvidia.com/gpu")

	testCases := []struct {
		name             string
		rs               *appsv1.ReplicaSet
		pods             []*v1.Pod
		expectedPodGroup *scheduling.PodGroup
	}{
		{
			name: "AddPodGroup: pod has ownerReferences and priorityClassName",
			pods: []*v1.Pod{
				{
					TypeMeta: metav1.TypeMeta{
						APIVersion: "v1",
						Kind:       "Pod",
					},
					ObjectMeta: metav1.ObjectMeta{
						Name:      "pod1",
						Namespace: namespace,
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion: "app/v1",
								Kind:       "ReplicaSet",
								Name:       "rs1",
								UID:        "7a09885b-b753-4924-9fba-77c0836bac20",
								Controller: &isController,
							},
						},
					},
					Spec: v1.PodSpec{
						PriorityClassName: "test-pc",
					},
				},
			},
			expectedPodGroup: &scheduling.PodGroup{
				TypeMeta: metav1.TypeMeta{
					APIVersion: "scheduling.volcano.sh/v1beta1",
					Kind:       "PodGroup",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      "podgroup-7a09885b-b753-4924-9fba-77c0836bac20",
					Namespace: namespace,
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion: "app/v1",
							Kind:       "ReplicaSet",
							Name:       "rs1",
							UID:        "7a09885b-b753-4924-9fba-77c0836bac20",
							Controller: &isController,
						},
					},
				},
				Spec: scheduling.PodGroupSpec{
					MinMember:         1,
					PriorityClassName: "test-pc",
				},
			},
		},
		{
			name: "AddPodGroup: pod has no ownerReferences or priorityClassName",
			pods: []*v1.Pod{
				{
					TypeMeta: metav1.TypeMeta{
						APIVersion: "v1",
						Kind:       "Pod",
					},
					ObjectMeta: metav1.ObjectMeta{
						Name:      "pod1",
						Namespace: namespace,
						UID:       types.UID("7a09885b-b753-4924-9fba-77c0836bac20"),
					},
				},
			},
			expectedPodGroup: &scheduling.PodGroup{
				TypeMeta: metav1.TypeMeta{
					APIVersion: "scheduling.volcano.sh/v1beta1",
					Kind:       "PodGroup",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      "podgroup-7a09885b-b753-4924-9fba-77c0836bac20",
					Namespace: namespace,
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion:         "v1",
							Kind:               "Pod",
							Name:               "pod1",
							UID:                "7a09885b-b753-4924-9fba-77c0836bac20",
							Controller:         &isController,
							BlockOwnerDeletion: &blockOwnerDeletion,
						},
					},
				},
				Spec: scheduling.PodGroupSpec{
					MinMember: 1,
				},
			},
		},
		{
			name: "AddPodGroup: pod owned by StatefulSet is keyed on owner UID",
			pods: []*v1.Pod{
				{
					TypeMeta: metav1.TypeMeta{
						APIVersion: "v1",
						Kind:       "Pod",
					},
					ObjectMeta: metav1.ObjectMeta{
						Name:      "pod1",
						Namespace: namespace,
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion: "apps/v1",
								Kind:       "StatefulSet",
								Name:       "ss1",
								UID:        "11111111-1111-1111-1111-111111111111",
								Controller: &isController,
							},
						},
					},
				},
			},
			expectedPodGroup: &scheduling.PodGroup{
				TypeMeta: metav1.TypeMeta{
					APIVersion: "scheduling.volcano.sh/v1beta1",
					Kind:       "PodGroup",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      "podgroup-11111111-1111-1111-1111-111111111111",
					Namespace: namespace,
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion: "apps/v1",
							Kind:       "StatefulSet",
							Name:       "ss1",
							UID:        "11111111-1111-1111-1111-111111111111",
							Controller: &isController,
						},
					},
				},
				Spec: scheduling.PodGroupSpec{MinMember: 1},
			},
		},
		{
			name: "AddPodGroup: pod owned by DaemonSet is keyed on owner UID",
			pods: []*v1.Pod{
				{
					TypeMeta: metav1.TypeMeta{
						APIVersion: "v1",
						Kind:       "Pod",
					},
					ObjectMeta: metav1.ObjectMeta{
						Name:      "pod1",
						Namespace: namespace,
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion: "apps/v1",
								Kind:       "DaemonSet",
								Name:       "ds1",
								UID:        "22222222-2222-2222-2222-222222222222",
								Controller: &isController,
							},
						},
					},
				},
			},
			expectedPodGroup: &scheduling.PodGroup{
				TypeMeta: metav1.TypeMeta{
					APIVersion: "scheduling.volcano.sh/v1beta1",
					Kind:       "PodGroup",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      "podgroup-22222222-2222-2222-2222-222222222222",
					Namespace: namespace,
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion: "apps/v1",
							Kind:       "DaemonSet",
							Name:       "ds1",
							UID:        "22222222-2222-2222-2222-222222222222",
							Controller: &isController,
						},
					},
				},
				Spec: scheduling.PodGroupSpec{MinMember: 1},
			},
		},
		{
			name: "AddPodGroup: pod owned by Job is keyed on owner UID",
			pods: []*v1.Pod{
				{
					TypeMeta: metav1.TypeMeta{
						APIVersion: "v1",
						Kind:       "Pod",
					},
					ObjectMeta: metav1.ObjectMeta{
						Name:      "pod1",
						Namespace: namespace,
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion: "batch/v1",
								Kind:       "Job",
								Name:       "job1",
								UID:        "33333333-3333-3333-3333-333333333333",
								Controller: &isController,
							},
						},
					},
				},
			},
			expectedPodGroup: &scheduling.PodGroup{
				TypeMeta: metav1.TypeMeta{
					APIVersion: "scheduling.volcano.sh/v1beta1",
					Kind:       "PodGroup",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      "podgroup-33333333-3333-3333-3333-333333333333",
					Namespace: namespace,
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion: "batch/v1",
							Kind:       "Job",
							Name:       "job1",
							UID:        "33333333-3333-3333-3333-333333333333",
							Controller: &isController,
						},
					},
				},
				Spec: scheduling.PodGroupSpec{MinMember: 1},
			},
		},
		{
			// FlyteWorkflow (a DAG-style CR owning heterogeneous tasks) must not
			// collapse its pods into one PodGroup keyed on the workflow UID. The
			// PG name falls back to the pod's own UID and the PG is owned by the
			// pod itself so it is garbage collected with the pod.
			name: "AddPodGroup: pod owned by non-gang CR (FlyteWorkflow) is keyed on pod UID",
			pods: []*v1.Pod{
				{
					TypeMeta: metav1.TypeMeta{
						APIVersion: "v1",
						Kind:       "Pod",
					},
					ObjectMeta: metav1.ObjectMeta{
						Name:      "workflow-task-pod",
						Namespace: namespace,
						UID:       types.UID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"),
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion: "dag.example.com/v1alpha1",
								Kind:       "FlyteWorkflow",
								Name:       "wf-1",
								UID:        "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
								Controller: &isController,
							},
						},
					},
				},
			},
			expectedPodGroup: &scheduling.PodGroup{
				TypeMeta: metav1.TypeMeta{
					APIVersion: "scheduling.volcano.sh/v1beta1",
					Kind:       "PodGroup",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      "podgroup-aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
					Namespace: namespace,
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion:         "v1",
							Kind:               "Pod",
							Name:               "workflow-task-pod",
							UID:                "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
							Controller:         &isController,
							BlockOwnerDeletion: &blockOwnerDeletion,
						},
					},
				},
				Spec: scheduling.PodGroupSpec{MinMember: 1},
			},
		},
		{
			// A non-controller OwnerReference (Controller=false) is ignored by
			// the gang-kind check; the pod is treated as bare and gets its own
			// per-pod PG.
			name: "AddPodGroup: non-controller gang-kind owner is ignored, per-pod PG",
			pods: []*v1.Pod{
				{
					TypeMeta: metav1.TypeMeta{
						APIVersion: "v1",
						Kind:       "Pod",
					},
					ObjectMeta: metav1.ObjectMeta{
						Name:      "pod1",
						Namespace: namespace,
						UID:       types.UID("cccccccc-cccc-cccc-cccc-cccccccccccc"),
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion: "apps/v1",
								Kind:       "ReplicaSet",
								Name:       "rs1",
								UID:        "dddddddd-dddd-dddd-dddd-dddddddddddd",
								// Controller unset → treat as non-controller.
							},
						},
					},
				},
			},
			expectedPodGroup: &scheduling.PodGroup{
				TypeMeta: metav1.TypeMeta{
					APIVersion: "scheduling.volcano.sh/v1beta1",
					Kind:       "PodGroup",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      "podgroup-cccccccc-cccc-cccc-cccc-cccccccccccc",
					Namespace: namespace,
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion:         "v1",
							Kind:               "Pod",
							Name:               "pod1",
							UID:                "cccccccc-cccc-cccc-cccc-cccccccccccc",
							Controller:         &isController,
							BlockOwnerDeletion: &blockOwnerDeletion,
						},
					},
				},
				Spec: scheduling.PodGroupSpec{MinMember: 1},
			},
		},
		{
			name: "AddPodGroup: pod owners with group-min-member annotation",
			rs: &appsv1.ReplicaSet{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "rs1",
					Namespace: namespace,
					UID:       "7a09885b-b753-4924-9fba-77c0836bac20",
					Annotations: map[string]string{
						scheduling.VolcanoGroupMinMemberAnnotationKey: "2",
					},
				},
				TypeMeta: metav1.TypeMeta{
					APIVersion: "v1",
					Kind:       "ReplicaSet",
				},
				Spec: appsv1.ReplicaSetSpec{
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{
							"app": "rs1",
						},
					},
					Replicas: &replicas,
					Template: v1.PodTemplateSpec{
						Spec: v1.PodSpec{
							Containers: []v1.Container{
								{
									Name: "container1",
									Resources: v1.ResourceRequirements{
										Requests: v1.ResourceList{
											gpuKey: resource.MustParse("1"),
										},
									},
								},
							},
						},
					},
				},
			},
			pods: []*v1.Pod{
				{
					TypeMeta: metav1.TypeMeta{
						APIVersion: "v1",
						Kind:       "Pod",
					},
					ObjectMeta: metav1.ObjectMeta{
						Name:      "pod1",
						Namespace: namespace,
						Labels: map[string]string{
							"app": "rs1",
						},
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion: "app/v1",
								Kind:       "ReplicaSet",
								Name:       "rs1",
								UID:        "7a09885b-b753-4924-9fba-77c0836bac20",
								Controller: &isController,
							},
						},
					},
					Spec: v1.PodSpec{
						Containers: []v1.Container{
							{
								Name: "container1",
								Resources: v1.ResourceRequirements{
									Requests: v1.ResourceList{
										gpuKey: resource.MustParse("1"),
									},
								},
							},
						},
					},
				},
				{
					TypeMeta: metav1.TypeMeta{
						APIVersion: "v1",
						Kind:       "Pod",
					},
					ObjectMeta: metav1.ObjectMeta{
						Name:      "pod2",
						Namespace: namespace,
						Labels: map[string]string{
							"app": "rs1",
						},
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion: "app/v1",
								Kind:       "ReplicaSet",
								Name:       "rs1",
								UID:        "7a09885b-b753-4924-9fba-77c0836bac20",
								Controller: &isController,
							},
						},
					},
					Spec: v1.PodSpec{
						Containers: []v1.Container{
							{
								Name: "container1",
								Resources: v1.ResourceRequirements{
									Requests: v1.ResourceList{
										gpuKey: resource.MustParse("1"),
									},
								},
							},
						},
					},
				},
			},
			expectedPodGroup: &scheduling.PodGroup{
				TypeMeta: metav1.TypeMeta{
					APIVersion: "scheduling.volcano.sh/v1beta1",
					Kind:       "PodGroup",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      "podgroup-7a09885b-b753-4924-9fba-77c0836bac20",
					Namespace: namespace,
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion: "app/v1",
							Kind:       "ReplicaSet",
							Name:       "rs1",
							UID:        "7a09885b-b753-4924-9fba-77c0836bac20",
							Controller: &isController,
						},
					},
				},
				Spec: scheduling.PodGroupSpec{
					MinMember: 2,
					MinResources: &v1.ResourceList{
						gpuKey: resource.MustParse("2"),
					},
				},
			},
		},
	}

	for _, testCase := range testCases {
		c := newFakeController()

		if testCase.rs != nil {
			rs, err := c.kubeClient.AppsV1().ReplicaSets(namespace).Create(context.TODO(), testCase.rs, metav1.CreateOptions{})
			if err != nil {
				t.Errorf("Case %s failed when creating replicaSet for %v", testCase.name, err)
			}

			c.addReplicaSet(rs)
		}

		for i := range testCase.pods {
			pod, err := c.kubeClient.CoreV1().Pods(testCase.pods[i].Namespace).Create(context.TODO(), testCase.pods[i], metav1.CreateOptions{})
			if err != nil {
				t.Errorf("Case %s failed when creating pod for %v", testCase.name, err)
			}

			c.addPod(pod)
			c.createNormalPodPGIfNotExist(pod)

			pg, err := c.vcClient.SchedulingV1beta1().PodGroups(pod.Namespace).Get(context.TODO(),
				testCase.expectedPodGroup.Name,
				metav1.GetOptions{},
			)
			if err != nil {
				t.Errorf("Case %s failed when getting podGroup for %v", testCase.name, err)
			}

			if false == equality.Semantic.DeepEqual(pg.OwnerReferences, testCase.expectedPodGroup.OwnerReferences) {
				t.Errorf("Case %s failed, expect %v, got %v", testCase.name, testCase.expectedPodGroup, pg)
			}

			newpod, err := c.kubeClient.CoreV1().Pods(testCase.pods[i].Namespace).Get(context.TODO(), pod.Name, metav1.GetOptions{})
			if err != nil {
				t.Errorf("Case %s failed when creating pod for %v", testCase.name, err)
			}

			podAnnotation := newpod.Annotations[scheduling.KubeGroupNameAnnotationKey]
			if testCase.expectedPodGroup.Name != podAnnotation {
				t.Errorf("Case %s failed, expect %v, got %v", testCase.name,
					testCase.expectedPodGroup.Name, podAnnotation)
			}

			if testCase.expectedPodGroup.Spec.PriorityClassName != pod.Spec.PriorityClassName {
				t.Errorf("Case %s failed, expect %v, got %v", testCase.name,
					testCase.expectedPodGroup.Spec.PriorityClassName, pod.Spec.PriorityClassName)
			}

			if pg.Spec.MinMember != testCase.expectedPodGroup.Spec.MinMember {
				t.Errorf("Case %s failed, expect %v, got %v", testCase.name, testCase.expectedPodGroup.Spec.MinMember, pg.Spec.MinMember)
			}

			if testCase.expectedPodGroup.Spec.MinResources != nil && false == equality.Semantic.DeepEqual(pg.Spec.MinResources.Name(gpuKey, resource.DecimalSI), testCase.expectedPodGroup.Spec.MinResources.Name(gpuKey, resource.DecimalSI)) {
				t.Errorf("Case %s failed, expect %v, got %v", testCase.name, testCase.expectedPodGroup.Spec.MinResources.Name(gpuKey, resource.DecimalSI), pg.Spec.MinResources.Name(gpuKey, resource.DecimalSI))
			}
		}
	}
}

func TestAddStatefulSet(t *testing.T) {
	namespace := "test"
	stsName := "sts-test"
	podName := "sts-test-0"
	defaultSchedulerPod := util.BuildPod(namespace, podName, "", v1.PodPending, api.BuildResourceList("1", "2Gi"), "", map[string]string{"app": stsName}, nil)
	defaultSchedulerPod.Spec.SchedulerName = "default-scheduler"
	volcanoSchedulerPod := util.BuildPod(namespace, podName, "", v1.PodPending, api.BuildResourceList("1", "2Gi"), "", map[string]string{"app": stsName, controllerRevisionHashLabelKey: "test"}, nil)
	volcanoSchedulerPod.Spec.SchedulerName = "volcano"
	existedPodWithPG := util.BuildPod(namespace, podName, "", v1.PodPending, api.BuildResourceList("1", "2Gi"), "lws-1-revision", map[string]string{"app": stsName}, nil)
	existedPodWithPG.Spec.SchedulerName = "volcano"

	testCases := []struct {
		name            string
		sts             *appsv1.StatefulSet
		existingPods    []*v1.Pod
		expectPGCreated bool
		expectPG        *scheduling.PodGroup
	}{
		{
			name: "StatefulSet with replicas > 0 and no existing pods",
			sts: &appsv1.StatefulSet{
				ObjectMeta: metav1.ObjectMeta{
					Name:      stsName,
					Namespace: namespace,
				},
				Spec: appsv1.StatefulSetSpec{
					Replicas: ptr.To[int32](1),
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"app": stsName},
					},
				},
			},
			existingPods:    nil,
			expectPGCreated: false,
		},
		{
			name: "StatefulSet with replicas > 0 and existing pod without scheduler name",
			sts: &appsv1.StatefulSet{
				ObjectMeta: metav1.ObjectMeta{
					Name:      stsName,
					Namespace: namespace,
				},
				Spec: appsv1.StatefulSetSpec{
					Replicas: ptr.To[int32](1),
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"app": stsName},
					},
				},
			},
			existingPods:    []*v1.Pod{defaultSchedulerPod},
			expectPGCreated: false,
		},
		{
			name: "StatefulSet with replicas > 0 and existing pod with volcano scheduler",
			sts: &appsv1.StatefulSet{
				ObjectMeta: metav1.ObjectMeta{
					Name:      stsName,
					Namespace: namespace,
				},
				Spec: appsv1.StatefulSetSpec{
					Replicas: ptr.To[int32](1),
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"app": stsName},
					},
				},
				Status: appsv1.StatefulSetStatus{
					UpdateRevision: "test",
				},
			},
			existingPods:    []*v1.Pod{volcanoSchedulerPod},
			expectPGCreated: true,
			expectPG: &scheduling.PodGroup{
				ObjectMeta: metav1.ObjectMeta{
					Name:            vcbatch.PodgroupNamePrefix + fmt.Sprintf("%s-%s", namespace, podName),
					Namespace:       namespace,
					OwnerReferences: newPGOwnerReferences(volcanoSchedulerPod),
					Labels:          map[string]string{},
					Annotations:     map[string]string{},
				},
				Spec: scheduling.PodGroupSpec{
					MinMember:    1,
					MinResources: ptr.To(controllerutil.CalTaskRequests(volcanoSchedulerPod, 1)),
				},
				Status: scheduling.PodGroupStatus{
					Phase: scheduling.PodGroupPending,
				},
			},
		},
		{
			name: "StatefulSet with existing pod already associated with podgroup",
			sts: &appsv1.StatefulSet{
				ObjectMeta: metav1.ObjectMeta{
					Name:      stsName,
					Namespace: namespace,
				},
				Spec: appsv1.StatefulSetSpec{
					Replicas: ptr.To[int32](1),
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"app": stsName},
					},
				},
			},
			existingPods:    []*v1.Pod{existedPodWithPG},
			expectPGCreated: false,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			c := newFakeController()

			for _, pod := range testCase.existingPods {
				_, err := c.kubeClient.CoreV1().Pods("test").Create(context.TODO(), pod, metav1.CreateOptions{})
				assert.NoError(t, err)
				c.podInformer.Informer().GetIndexer().Add(pod)
			}

			c.addStatefulSet(testCase.sts)
			expectedPGName := vcbatch.PodgroupNamePrefix + fmt.Sprintf("%s-%s", namespace, podName)
			pg, err := c.vcClient.SchedulingV1beta1().PodGroups("test").Get(context.TODO(), expectedPGName, metav1.GetOptions{})
			if testCase.expectPGCreated {
				assert.NoError(t, err)
				assert.Equal(t, pg, testCase.expectPG)
			} else {
				assert.True(t, apierrors.IsNotFound(err))
			}
		})
	}
}

func Test_createOrUpdateNormalPodPG(t *testing.T) {
	namespace := "test"
	replicas := int32(2)
	isController := true
	gpuKey := v1.ResourceName("nvidia.com/gpu")

	t.Run("Scenario 1: Create normal pod group", func(t *testing.T) {
		c := newFakeController()

		pod := &v1.Pod{
			TypeMeta: metav1.TypeMeta{
				APIVersion: "v1",
				Kind:       "Pod",
			},
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pod1",
				Namespace: namespace,
				Labels: map[string]string{
					"app": "sts1",
				},
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: "app/v1",
						Kind:       "StatefulSet",
						Name:       "sts1",
						UID:        "7a09885b-b753-4924-9fba-77c0836bac20",
						Controller: &isController,
					},
				},
			},
			Spec: v1.PodSpec{
				Containers: []v1.Container{
					{
						Name: "container1",
						Resources: v1.ResourceRequirements{
							Requests: v1.ResourceList{
								gpuKey: resource.MustParse("1"),
							},
						},
					},
				},
			},
		}

		pod, err := c.kubeClient.CoreV1().Pods(namespace).Create(context.TODO(), pod, metav1.CreateOptions{})
		if err != nil {
			t.Errorf("Case 1 failed when creating pod for %v", err)
		}

		sts := &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "sts1",
				Namespace: namespace,
				UID:       "7a09885b-b753-4924-9fba-77c0836bac20",
				Annotations: map[string]string{
					scheduling.VolcanoGroupMinMemberAnnotationKey: "2",
				},
			},
			TypeMeta: metav1.TypeMeta{
				APIVersion: "v1",
				Kind:       "StatefulSet",
			},
			Spec: appsv1.StatefulSetSpec{
				Selector: &metav1.LabelSelector{
					MatchLabels: map[string]string{
						"app": "sts1",
					},
				},
				Replicas: &replicas,
				Template: v1.PodTemplateSpec{
					Spec: v1.PodSpec{
						Containers: []v1.Container{
							{
								Name: "container1",
								Resources: v1.ResourceRequirements{
									Requests: v1.ResourceList{
										gpuKey: resource.MustParse("1"),
									},
								},
							},
						},
					},
				},
			},
		}

		sts, err = c.kubeClient.AppsV1().StatefulSets(namespace).Create(context.TODO(), sts, metav1.CreateOptions{})
		if err != nil {
			t.Errorf("Case 1 failed when creating sts for %v: %v", sts, err)
		}

		expectedPodGroup := &scheduling.PodGroup{
			TypeMeta: metav1.TypeMeta{
				APIVersion: "scheduling.volcano.sh/v1beta1",
				Kind:       "PodGroup",
			},
			ObjectMeta: metav1.ObjectMeta{
				Name:      "podgroup-7a09885b-b753-4924-9fba-77c0836bac20",
				Namespace: namespace,
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: "app/v1",
						Kind:       "StatefulSet",
						Name:       "sts1",
						UID:        "7a09885b-b753-4924-9fba-77c0836bac20",
						Controller: &isController,
					},
				},
			},
			Spec: scheduling.PodGroupSpec{
				MinMember: 2,
				MinResources: &v1.ResourceList{
					gpuKey: resource.MustParse("2"),
				},
			},
		}

		c.vcInformerFactory.Scheduling().V1beta1().PodGroups().Informer()
		c.vcInformerFactory.Start(context.TODO().Done())
		cache.WaitForNamedCacheSync("", context.TODO().Done(), c.vcInformerFactory.Scheduling().V1beta1().PodGroups().Informer().HasSynced)

		c.createOrUpdateNormalPodPG(pod)
		pg, err := c.vcClient.SchedulingV1beta1().PodGroups(pod.Namespace).Get(context.TODO(), "podgroup-7a09885b-b753-4924-9fba-77c0836bac20", metav1.GetOptions{})
		if err != nil {
			t.Errorf("Case 1 failed when getting podGroup for %v", err)
		}

		if false == equality.Semantic.DeepEqual(pg.OwnerReferences, expectedPodGroup.OwnerReferences) {
			t.Errorf("Case 1 failed, expect %v, got %v", expectedPodGroup, pg)
		}

		if expectedPodGroup.Spec.PriorityClassName != pod.Spec.PriorityClassName {
			t.Errorf("Case 1 failed, expect %v, got %v",
				expectedPodGroup.Spec.PriorityClassName, pod.Spec.PriorityClassName)
		}

		if pg.Spec.MinMember != expectedPodGroup.Spec.MinMember {
			t.Errorf("Case 1 failed, expect %v, got %v", expectedPodGroup.Spec.MinMember, pg.Spec.MinMember)
		}

		if expectedPodGroup.Spec.MinResources != nil && false == equality.Semantic.DeepEqual(pg.Spec.MinResources.Name(gpuKey, resource.DecimalSI), expectedPodGroup.Spec.MinResources.Name(gpuKey, resource.DecimalSI)) {
			t.Errorf("Case 1 failed, expect %v, got %v", expectedPodGroup.Spec.MinResources.Name(gpuKey, resource.DecimalSI), pg.Spec.MinResources.Name(gpuKey, resource.DecimalSI))
		}
	})

	t.Run("Scenario 2: Update normal pod group", func(t *testing.T) {
		c := newFakeController()

		pod := &v1.Pod{
			TypeMeta: metav1.TypeMeta{
				APIVersion: "v1",
				Kind:       "Pod",
			},
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pod1",
				Namespace: namespace,
				Labels: map[string]string{
					"app": "sts1",
				},
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: "app/v1",
						Kind:       "StatefulSet",
						Name:       "sts1",
						UID:        "7a09885b-b753-4924-9fba-77c0836bac20",
						Controller: &isController,
					},
				},
			},
			Spec: v1.PodSpec{
				Containers: []v1.Container{
					{
						Name: "container1",
						Resources: v1.ResourceRequirements{
							Requests: v1.ResourceList{
								gpuKey: resource.MustParse("1"),
							},
						},
					},
				},
			},
		}

		pod, err := c.kubeClient.CoreV1().Pods(namespace).Create(context.TODO(), pod, metav1.CreateOptions{})
		if err != nil {
			t.Errorf("Case 2 failed when creating pod for %v", err)
		}

		sts := &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "sts1",
				Namespace: namespace,
				UID:       "7a09885b-b753-4924-9fba-77c0836bac20",
				Annotations: map[string]string{
					scheduling.VolcanoGroupMinMemberAnnotationKey: "2",
				},
			},
			TypeMeta: metav1.TypeMeta{
				APIVersion: "v1",
				Kind:       "StatefulSet",
			},
			Spec: appsv1.StatefulSetSpec{
				Selector: &metav1.LabelSelector{
					MatchLabels: map[string]string{
						"app": "sts1",
					},
				},
				Replicas: &replicas,
				Template: v1.PodTemplateSpec{
					Spec: v1.PodSpec{
						Containers: []v1.Container{
							{
								Name: "container1",
								Resources: v1.ResourceRequirements{
									Requests: v1.ResourceList{
										gpuKey: resource.MustParse("1"),
									},
								},
							},
						},
					},
				},
			},
		}

		sts, err = c.kubeClient.AppsV1().StatefulSets(namespace).Create(context.TODO(), sts, metav1.CreateOptions{})
		if err != nil {
			t.Errorf("Case 2 failed when creating sts for %v: %v", sts, err)
		}

		existingPodGroup := &scheduling.PodGroup{
			TypeMeta: metav1.TypeMeta{
				APIVersion: "scheduling.volcano.sh/v1beta1",
				Kind:       "PodGroup",
			},
			ObjectMeta: metav1.ObjectMeta{
				Name:      "podgroup-7a09885b-b753-4924-9fba-77c0836bac20",
				Namespace: namespace,
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: "app/v1",
						Kind:       "StatefulSet",
						Name:       "sts1",
						UID:        "7a09885b-b753-4924-9fba-77c0836bac20",
						Controller: &isController,
					},
				},
			},
			Spec: scheduling.PodGroupSpec{
				MinMember: 3,
				MinResources: &v1.ResourceList{
					gpuKey: resource.MustParse("10"),
				},
			},
		}

		existingPodGroup, err = c.vcClient.SchedulingV1beta1().PodGroups(namespace).Create(context.TODO(), existingPodGroup, metav1.CreateOptions{})
		if err != nil {
			t.Errorf("Case 2 failed when creating podGroup for %v: %v", existingPodGroup, err)
		}

		expectedPodGroup := &scheduling.PodGroup{
			TypeMeta: metav1.TypeMeta{
				APIVersion: "scheduling.volcano.sh/v1beta1",
				Kind:       "PodGroup",
			},
			ObjectMeta: metav1.ObjectMeta{
				Name:      "podgroup-7a09885b-b753-4924-9fba-77c0836bac20",
				Namespace: namespace,
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: "app/v1",
						Kind:       "StatefulSet",
						Name:       "sts1",
						UID:        "7a09885b-b753-4924-9fba-77c0836bac20",
						Controller: &isController,
					},
				},
			},
			Spec: scheduling.PodGroupSpec{
				MinMember: 2,
				MinResources: &v1.ResourceList{
					gpuKey: resource.MustParse("2"),
				},
			},
		}

		c.vcInformerFactory.Scheduling().V1beta1().PodGroups().Informer()
		c.vcInformerFactory.Start(context.TODO().Done())
		cache.WaitForNamedCacheSync("", context.TODO().Done(), c.vcInformerFactory.Scheduling().V1beta1().PodGroups().Informer().HasSynced)

		c.createOrUpdateNormalPodPG(pod)
		pg, err := c.vcClient.SchedulingV1beta1().PodGroups(pod.Namespace).Get(context.TODO(), "podgroup-7a09885b-b753-4924-9fba-77c0836bac20", metav1.GetOptions{})
		if err != nil {
			t.Errorf("Case 2 failed when getting podGroup for %v", err)
		}

		if false == equality.Semantic.DeepEqual(pg.OwnerReferences, expectedPodGroup.OwnerReferences) {
			t.Errorf("Case 2 failed, expect %v, got %v", expectedPodGroup, pg)
		}

		if expectedPodGroup.Spec.PriorityClassName != pod.Spec.PriorityClassName {
			t.Errorf("Case 2 failed, expect %v, got %v",
				expectedPodGroup.Spec.PriorityClassName, pod.Spec.PriorityClassName)
		}

		if pg.Spec.MinMember != expectedPodGroup.Spec.MinMember {
			t.Errorf("Case 2 failed, expect %v, got %v", expectedPodGroup.Spec.MinMember, pg.Spec.MinMember)
		}

		if expectedPodGroup.Spec.MinResources != nil && false == equality.Semantic.DeepEqual(pg.Spec.MinResources.Name(gpuKey, resource.DecimalSI), expectedPodGroup.Spec.MinResources.Name(gpuKey, resource.DecimalSI)) {
			t.Errorf("Case 2 failed, expect %v, got %v", expectedPodGroup.Spec.MinResources.Name(gpuKey, resource.DecimalSI), pg.Spec.MinResources.Name(gpuKey, resource.DecimalSI))
		}
	})
}

func Test_pgcontroller_buildPodGroupFromPod(t *testing.T) {
	// Common test data
	podName := "test-pod"
	podNamespace := "test-ns"
	pgName := "test-pg"
	podUID := types.UID("test-pod-uid")
	isController := true
	replicas := int32(3) // For scenario 2

	// Scenario 1: Do not inherit upper resource annotations
	t.Run("Scenario 1: Do not inherit upper resource annotations", func(t *testing.T) {
		c := newFakeController()
		c.inheritOwnerAnnotations = false

		// Create test pod with annotations and labels
		pod := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      podName,
				Namespace: podNamespace,
				UID:       podUID,
				Annotations: map[string]string{
					scheduling.QueueNameAnnotationKey: "test-queue",
					scheduling.PodPreemptable:         "true",
				},
				Labels: map[string]string{
					scheduling.CooldownTime: "60s",
				},
			},
			Spec: v1.PodSpec{
				PriorityClassName: "high-priority",
				Containers: []v1.Container{{
					Name: "test-container",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{
							v1.ResourceCPU: resource.MustParse("1"),
						},
					},
				}},
			},
		}

		// Execute test function
		resultPG := c.buildPodGroupFromPod(pod, pgName)

		// Verify basic fields
		if resultPG == nil {
			t.Fatal("resultPG should not be nil")
		}
		if resultPG.Name != pgName {
			t.Errorf("expected PG name %s, got %s", pgName, resultPG.Name)
		}
		if resultPG.Namespace != podNamespace {
			t.Errorf("expected PG namespace %s, got %s", podNamespace, resultPG.Namespace)
		}

		// Verify Spec fields
		if resultPG.Spec.MinMember != 1 {
			t.Errorf("expected MinMember 1, got %d", resultPG.Spec.MinMember)
		}
		if resultPG.Spec.PriorityClassName != "high-priority" {
			t.Errorf("expected PriorityClassName 'high-priority', got %s", resultPG.Spec.PriorityClassName)
		}
		if resultPG.Spec.Queue != "test-queue" {
			t.Errorf("expected Queue 'test-queue', got %s", resultPG.Spec.Queue)
		}

		// Verify MinResources (use reflect.DeepEqual for complex comparison)
		expectedResources := v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")}
		if !reflect.DeepEqual(resultPG.Spec.MinResources.Cpu().AsApproximateFloat64(), expectedResources.Cpu().AsApproximateFloat64()) {
			t.Errorf("expected MinResources %v, got %v", expectedResources, *resultPG.Spec.MinResources)
		}

		// Verify annotations and labels
		if resultPG.Annotations[scheduling.PodPreemptable] != "true" {
			t.Errorf("expected annotation %s: 'true', got %s", scheduling.PodPreemptable, resultPG.Annotations[scheduling.PodPreemptable])
		}
		if resultPG.Labels[scheduling.CooldownTime] != "60s" {
			t.Errorf("expected label %s: '60s', got %s", scheduling.CooldownTime, resultPG.Labels[scheduling.CooldownTime])
		}

		// Verify OwnerReferences
		if len(resultPG.OwnerReferences) != 1 {
			t.Fatalf("expected 1 OwnerReference, got %d", len(resultPG.OwnerReferences))
		}
		ownerRef := resultPG.OwnerReferences[0]
		if ownerRef.UID != podUID || ownerRef.Controller == nil || !*ownerRef.Controller {
			t.Errorf("invalid OwnerReference: expected controller %s, got %+v", podUID, ownerRef)
		}
	})

	// Scenario 2: Inherit upper resource annotations
	t.Run("Scenario 2: Inherit upper resource annotations", func(t *testing.T) {
		c := newFakeController()
		c.inheritOwnerAnnotations = true
		ownerUID := types.UID("owner-uid")

		// Create upper ReplicaSet with annotations
		rs := &appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "rs-owner",
				Namespace: podNamespace,
				UID:       ownerUID,
				Annotations: map[string]string{
					scheduling.VolcanoGroupMinMemberAnnotationKey: "3",
					scheduling.AnnotationPrefix + "custom-key":    "custom-value",
					scheduling.JDBMinAvailable:                    "2",
				},
			},
			Spec: appsv1.ReplicaSetSpec{
				Replicas: &replicas,
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "test"}},
				Template: v1.PodTemplateSpec{
					Spec: v1.PodSpec{Containers: []v1.Container{{
						Name: "test-container",
						Resources: v1.ResourceRequirements{
							Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")},
						},
					}}},
				},
			},
		}
		// Add ReplicaSet to fake client
		if _, err := c.kubeClient.AppsV1().ReplicaSets(podNamespace).Create(context.TODO(), rs, metav1.CreateOptions{}); err != nil {
			t.Fatalf("failed to create ReplicaSet: %v", err)
		}

		// Create pod with OwnerReference to ReplicaSet
		pod := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      podName,
				Namespace: podNamespace,
				UID:       podUID,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1",
					Kind:       "ReplicaSet",
					Name:       "rs-owner",
					UID:        ownerUID,
					Controller: &isController,
				}},
				Annotations: map[string]string{scheduling.JDBMinAvailable: "1"}, // Should overwrite upper annotation
			},
			Spec: v1.PodSpec{
				PriorityClassName: "low-priority",
				Containers: []v1.Container{{
					Name: "test-container",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")},
					},
				}},
			},
		}

		// Execute test function
		resultPG := c.buildPodGroupFromPod(pod, pgName)

		// Verify inherited annotations and MinMember
		if resultPG.Spec.MinMember != 3 {
			t.Errorf("expected MinMember 3, got %d", resultPG.Spec.MinMember)
		}
		if resultPG.Annotations[scheduling.AnnotationPrefix+"custom-key"] != "custom-value" {
			t.Errorf("expected annotation %s: 'custom-value', got %s", scheduling.AnnotationPrefix+"custom-key", resultPG.Annotations[scheduling.AnnotationPrefix+"custom-key"])
		}
		if resultPG.Annotations[scheduling.JDBMinAvailable] != "1" {
			t.Errorf("expected annotation %s: '1', got %s", scheduling.JDBMinAvailable, resultPG.Annotations[scheduling.JDBMinAvailable])
		}
		if _, ok := resultPG.Annotations[scheduling.JDBMaxUnavailable]; ok {
			t.Error("unexpected JDBMaxUnavailable annotation (should be overwritten by JDBMinAvailable)")
		}

		// Verify MinResources (3 replicas * 1 CPU = 3 CPU)
		expectedResources := v1.ResourceList{v1.ResourceCPU: resource.MustParse("3")}
		if !reflect.DeepEqual(resultPG.Spec.MinResources.Cpu().AsApproximateFloat64(), expectedResources.Cpu().AsApproximateFloat64()) {
			t.Errorf("expected MinResources %v, got %v", expectedResources, *resultPG.Spec.MinResources)
		}
	})

	// Scenario 3: Inherit upper annotations with JDBMaxUnavailable
	t.Run("Scenario 3: Inherit upper annotations with JDBMaxUnavailable", func(t *testing.T) {
		c := newFakeController()
		c.inheritOwnerAnnotations = true
		ownerUID := types.UID("owner-uid-3")

		// Create upper ReplicaSet with JDBMaxUnavailable annotation
		rs := &appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "rs-owner-3",
				Namespace: podNamespace,
				UID:       ownerUID,
				Annotations: map[string]string{
					scheduling.VolcanoGroupMinMemberAnnotationKey: "3",
					scheduling.JDBMaxUnavailable:                  "20%",
				},
			},
			Spec: appsv1.ReplicaSetSpec{
				Replicas: &replicas,
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "test3"}},
				Template: v1.PodTemplateSpec{
					Spec: v1.PodSpec{Containers: []v1.Container{{
						Name: "test-container",
						Resources: v1.ResourceRequirements{
							Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")},
						},
					}}},
				},
			},
		}
		if _, err := c.kubeClient.AppsV1().ReplicaSets(podNamespace).Create(context.TODO(), rs, metav1.CreateOptions{}); err != nil {
			t.Fatalf("failed to create ReplicaSet: %v", err)
		}

		// Create pod with OwnerReference to ReplicaSet
		pod := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      podName + "-3",
				Namespace: podNamespace,
				UID:       types.UID("pod-uid-3"),
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1",
					Kind:       "ReplicaSet",
					Name:       "rs-owner-3",
					UID:        ownerUID,
					Controller: &isController,
				}},
			},
			Spec: v1.PodSpec{Containers: []v1.Container{{
				Name: "test-container",
				Resources: v1.ResourceRequirements{
					Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")},
				},
			}}},
		}

		// Execute test function
		resultPG := c.buildPodGroupFromPod(pod, pgName)

		// Verify JDBMaxUnavailable is inherited
		if resultPG.Annotations[scheduling.JDBMaxUnavailable] != "20%" {
			t.Errorf("expected JDBMaxUnavailable '20%%', got %s", resultPG.Annotations[scheduling.JDBMaxUnavailable])
		}
		// Verify no JDBMinAvailable annotation
		if _, ok := resultPG.Annotations[scheduling.JDBMinAvailable]; ok {
			t.Error("unexpected JDBMinAvailable annotation")
		}
	})
}

func Test_pgcontroller_updateExistingPodGroup(t *testing.T) {
	// Common test data
	podName := "test-pod"
	podNamespace := "test-ns"
	pgName := "test-pg"
	podUID := types.UID("test-pod-uid")

	t.Run("Sts spec/annotations/labels updated", func(t *testing.T) {
		c := newFakeController()
		c.inheritOwnerAnnotations = false

		// Create test pod with annotations and labels
		pod := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      podName,
				Namespace: podNamespace,
				UID:       podUID,
				Annotations: map[string]string{
					scheduling.QueueNameAnnotationKey: "test-queue",
					scheduling.PodPreemptable:         "true",
				},
				Labels: map[string]string{
					scheduling.CooldownTime: "60s",
				},
			},
			Spec: v1.PodSpec{
				PriorityClassName: "high-priority",
				Containers: []v1.Container{{
					Name: "test-container",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{
							v1.ResourceCPU: resource.MustParse("1"),
						},
					},
				}},
			},
		}

		// Execute test function
		currentPG := c.buildPodGroupFromPod(pod, pgName)

		// Spec changed
		currentPG.Spec.MinMember = 2
		isUpdated := c.shouldUpdateExistingPodGroup(currentPG, pod)
		if !isUpdated {
			t.Error("expected isUpdated true, got false")
		}

		// Labels changed
		currentPG.Labels[scheduling.CooldownTime] = "120s"
		isUpdated = c.shouldUpdateExistingPodGroup(currentPG, pod)
		if !isUpdated {
			t.Error("expected isUpdated true, got false")
		}

		// Annotations changed
		currentPG.Annotations[scheduling.PodPreemptable] = "false"
		isUpdated = c.shouldUpdateExistingPodGroup(currentPG, pod)
		if !isUpdated {
			t.Error("expected isUpdated true, got false")
		}
	})
}

func TestBuildPodGroupFromPodWithNetworkTopology(t *testing.T) {
	namespace := "test"

	testCases := []struct {
		name                    string
		pod                     *v1.Pod
		expectedNetworkTopology *scheduling.NetworkTopologySpec
	}{
		{
			name: "Pod with NetworkTopology annotations - hard mode with tier",
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod",
					Namespace: namespace,
					Annotations: map[string]string{
						topologyv1alpha1.NetworkTopologyModeAnnotationKey:        "hard",
						topologyv1alpha1.NetworkTopologyHighestTierAnnotationKey: "2",
					},
				},
				Spec: v1.PodSpec{
					Containers: []v1.Container{
						{
							Name:  "test-container",
							Image: "test-image",
						},
					},
				},
			},
			expectedNetworkTopology: &scheduling.NetworkTopologySpec{
				Mode:               scheduling.HardNetworkTopologyMode,
				HighestTierAllowed: ptr.To(2),
			},
		},
		{
			name: "Pod with NetworkTopology annotations - soft mode only",
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod",
					Namespace: namespace,
					Annotations: map[string]string{
						topologyv1alpha1.NetworkTopologyModeAnnotationKey: "soft",
					},
				},
				Spec: v1.PodSpec{
					Containers: []v1.Container{
						{
							Name:  "test-container",
							Image: "test-image",
						},
					},
				},
			},
			expectedNetworkTopology: &scheduling.NetworkTopologySpec{
				Mode:               scheduling.SoftNetworkTopologyMode,
				HighestTierAllowed: nil,
			},
		},
		{
			name: "Pod with tier annotation only - should default to hard mode",
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod",
					Namespace: namespace,
					Annotations: map[string]string{
						topologyv1alpha1.NetworkTopologyHighestTierAnnotationKey: "1",
					},
				},
				Spec: v1.PodSpec{
					Containers: []v1.Container{
						{
							Name:  "test-container",
							Image: "test-image",
						},
					},
				},
			},
			expectedNetworkTopology: &scheduling.NetworkTopologySpec{
				Mode:               scheduling.HardNetworkTopologyMode,
				HighestTierAllowed: ptr.To(1),
			},
		},
		{
			name: "Pod without NetworkTopology annotations",
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod",
					Namespace: namespace,
				},
				Spec: v1.PodSpec{
					Containers: []v1.Container{
						{
							Name:  "test-container",
							Image: "test-image",
						},
					},
				},
			},
			expectedNetworkTopology: nil,
		},
		{
			name: "Pod with invalid mode annotation - should default to hard",
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod",
					Namespace: namespace,
					Annotations: map[string]string{
						topologyv1alpha1.NetworkTopologyModeAnnotationKey:        "invalid",
						topologyv1alpha1.NetworkTopologyHighestTierAnnotationKey: "3",
					},
				},
				Spec: v1.PodSpec{
					Containers: []v1.Container{
						{
							Name:  "test-container",
							Image: "test-image",
						},
					},
				},
			},
			expectedNetworkTopology: &scheduling.NetworkTopologySpec{
				Mode:               scheduling.HardNetworkTopologyMode,
				HighestTierAllowed: ptr.To(3),
			},
		},
	}

	controller := newFakeController()

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			pgName := "test-podgroup"
			podGroup := controller.buildPodGroupFromPod(testCase.pod, pgName)

			assert.NotNil(t, podGroup)
			assert.Equal(t, pgName, podGroup.Name)
			assert.Equal(t, namespace, podGroup.Namespace)
			assert.Equal(t, testCase.expectedNetworkTopology, podGroup.Spec.NetworkTopology)
		})
	}
}

func TestNoPodGroupCreatedForWhenKubeGroupNameAnnotationExists(t *testing.T) {
	setup := func(t *testing.T) (*pgcontroller, string, string) {
		c := newFakeController()
		namespace := "test"
		pgName := "existing-pg"
		podGroup := &scheduling.PodGroup{
			ObjectMeta: metav1.ObjectMeta{
				Name:      pgName,
				Namespace: namespace,
			},
			Spec: scheduling.PodGroupSpec{
				MinMember: 1,
			},
		}
		_, err := c.vcClient.SchedulingV1beta1().PodGroups(namespace).Create(context.TODO(), podGroup, metav1.CreateOptions{})
		assert.NoError(t, err)
		return c, namespace, pgName
	}

	t.Run("Replicaset shall not create new podgroup", func(t *testing.T) {
		c, namespace, pgName := setup(t)
		podName := "rs-pod-with-pg-annotation"
		rsUID := types.UID("rs-uid-123")

		rs := &appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "rs1",
				Namespace: namespace,
				UID:       rsUID,
			},
			Spec: appsv1.ReplicaSetSpec{
				Replicas: ptr.To[int32](1),
				Selector: &metav1.LabelSelector{
					MatchLabels: map[string]string{"app": "rs1"},
				},
				Template: v1.PodTemplateSpec{
					Spec: v1.PodSpec{
						SchedulerName: "volcano",
					},
				},
			},
		}
		pod := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      podName,
				Namespace: namespace,
				Annotations: map[string]string{
					scheduling.KubeGroupNameAnnotationKey: pgName,
				},
				Labels: map[string]string{"app": "rs1"},
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: "apps/v1",
						Kind:       "ReplicaSet",
						Name:       "rs1",
						UID:        rsUID,
						Controller: ptr.To(true),
					},
				},
			},
			Spec: v1.PodSpec{
				SchedulerName: "volcano",
			},
		}
		_, err := c.kubeClient.AppsV1().ReplicaSets(namespace).Create(context.TODO(), rs, metav1.CreateOptions{})
		assert.NoError(t, err)
		c.addReplicaSet(rs)
		_, err = c.kubeClient.CoreV1().Pods(namespace).Create(context.TODO(), pod, metav1.CreateOptions{})
		assert.NoError(t, err)
		c.podInformer.Informer().GetIndexer().Add(pod)
		c.addPod(pod)
		c.processNextReq()
		c.updateReplicaSet(rs, rs)
		pgList, err := c.vcClient.SchedulingV1beta1().PodGroups(namespace).List(context.TODO(), metav1.ListOptions{})
		assert.NoError(t, err)
		names := make([]string, 0, len(pgList.Items))
		for _, pg := range pgList.Items {
			names = append(names, pg.Name)
		}
		assert.Equal(t, 1, len(pgList.Items), "Expected 1 PodGroup, found %d: %v", len(pgList.Items), names)
	})

	t.Run("StatefulSet shall not create new podgroup", func(t *testing.T) {
		c, namespace, pgName := setup(t)
		podName := "sts-pod-with-pg-annotation"
		stsUID := types.UID("sts-uid-123")

		// The important part here is that the pod shall contain the controllerRevisionHashLabelKey label
		// matching the StatefulSet's UpdateRevision to simulate that it is created by a StatefulSet controller.
		sts := &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "sts1",
				Namespace: namespace,
				UID:       stsUID,
			},
			Spec: appsv1.StatefulSetSpec{
				Replicas: ptr.To[int32](1),
				Selector: &metav1.LabelSelector{
					MatchLabels: map[string]string{"app": "sts1"},
				},
				Template: v1.PodTemplateSpec{
					Spec: v1.PodSpec{
						SchedulerName: "volcano",
					},
				},
			},
			Status: appsv1.StatefulSetStatus{
				UpdateRevision: "test-revision",
			},
		}
		pod := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      podName,
				Namespace: namespace,
				Annotations: map[string]string{
					scheduling.KubeGroupNameAnnotationKey: pgName,
				},
				Labels: map[string]string{
					"app":                          "sts1",
					controllerRevisionHashLabelKey: "test-revision",
				},
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: "apps/v1",
						Kind:       "StatefulSet",
						Name:       "sts1",
						UID:        stsUID,
						Controller: ptr.To(true),
					},
				},
			},
			Spec: v1.PodSpec{
				SchedulerName: "volcano",
			},
		}
		_, err := c.kubeClient.AppsV1().StatefulSets(namespace).Create(context.TODO(), sts, metav1.CreateOptions{})
		assert.NoError(t, err)
		c.addStatefulSet(sts)
		_, err = c.kubeClient.CoreV1().Pods(namespace).Create(context.TODO(), pod, metav1.CreateOptions{})
		assert.NoError(t, err)
		c.podInformer.Informer().GetIndexer().Add(pod)
		c.addPod(pod)
		c.processNextReq()
		c.updateStatefulSet(sts, sts)
		pgList, err := c.vcClient.SchedulingV1beta1().PodGroups(namespace).List(context.TODO(), metav1.ListOptions{})
		assert.NoError(t, err)
		names := make([]string, 0, len(pgList.Items))
		for _, pg := range pgList.Items {
			names = append(names, pg.Name)
		}
		assert.Equal(t, 1, len(pgList.Items), "Expected 1 PodGroup, found %d: %v", len(pgList.Items), names)
	})
}

// Two pods owned by the same non-gang CR (e.g. a FlyteWorkflow) must land in
// two distinct PodGroups. This is the core behavior that prevents a DAG-style
// workflow's launcher and worker pods from sharing a single PG and tripping
// volcano's minMember/phase-Completed logic.
func TestAddPodGroup_NonGangOwnerProducesDistinctPodGroups(t *testing.T) {
	namespace := "test"
	isController := true
	workflowUID := types.UID("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")

	c := newFakeController()

	makePod := func(name string, uid types.UID) *v1.Pod {
		return &v1.Pod{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: namespace,
				UID:       uid,
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: "dag.example.com/v1alpha1",
						Kind:       "FlyteWorkflow",
						Name:       "wf-1",
						UID:        workflowUID,
						Controller: &isController,
					},
				},
			},
		}
	}

	launcher := makePod("wf-1-launcher", types.UID("aaaaaaaa-0000-0000-0000-000000000001"))
	worker := makePod("wf-1-worker", types.UID("aaaaaaaa-0000-0000-0000-000000000002"))

	for _, pod := range []*v1.Pod{launcher, worker} {
		created, err := c.kubeClient.CoreV1().Pods(pod.Namespace).Create(context.TODO(), pod, metav1.CreateOptions{})
		if err != nil {
			t.Fatalf("failed to create pod %s: %v", pod.Name, err)
		}
		if err := c.createNormalPodPGIfNotExist(created); err != nil {
			t.Fatalf("failed to create PG for pod %s: %v", pod.Name, err)
		}
	}

	pgs, err := c.vcClient.SchedulingV1beta1().PodGroups(namespace).List(context.TODO(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("failed to list podgroups: %v", err)
	}
	if len(pgs.Items) != 2 {
		t.Fatalf("expected 2 distinct PodGroups for 2 pods owned by the same FlyteWorkflow, got %d", len(pgs.Items))
	}

	workflowPGName := "podgroup-" + string(workflowUID)
	for _, pg := range pgs.Items {
		if pg.Name == workflowPGName {
			t.Errorf("pg %q was keyed on the FlyteWorkflow UID; per-pod keying expected", pg.Name)
		}
	}
}

// TestAddReplicaSet_ZeroReplicasOnlyDeletesPodGroupWithoutActivePods covers
// the stale replicas=0 event a Deployment's new ReplicaSet always emits: the
// PodGroup must survive while the ReplicaSet still owns an active pod and must
// still be deleted once the pods are gone, terminating, or terminal.
func TestAddReplicaSet_ZeroReplicasOnlyDeletesPodGroupWithoutActivePods(t *testing.T) {
	namespace := "test"
	rsUID := types.UID("9e0857f9-0000-0000-0000-000000000001")
	pgName := "podgroup-" + string(rsUID)
	labels := map[string]string{"app": "verify"}
	now := metav1.Now()

	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Name: "verify-7d48f9c794", Namespace: namespace, UID: rsUID},
		Spec: appsv1.ReplicaSetSpec{
			Replicas: ptr.To[int32](0),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
		},
	}
	ownedPod := func(name string, mutate func(*v1.Pod)) *v1.Pod {
		pod := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: namespace,
				UID:       types.UID("pod-" + name),
				Labels:    labels,
				OwnerReferences: []metav1.OwnerReference{
					*metav1.NewControllerRef(rs, appsv1.SchemeGroupVersion.WithKind("ReplicaSet")),
				},
			},
			Status: v1.PodStatus{Phase: v1.PodPending},
		}
		if mutate != nil {
			mutate(pod)
		}
		return pod
	}

	testCases := []struct {
		name          string
		pods          []*v1.Pod
		expectDeleted bool
	}{
		{
			name:          "no pods: stale or genuine scale-down, delete",
			expectDeleted: true,
		},
		{
			name:          "pending pod already bound to the PodGroup: keep",
			pods:          []*v1.Pod{ownedPod("verify-pps5w", nil)},
			expectDeleted: false,
		},
		{
			name: "running pod: keep",
			pods: []*v1.Pod{ownedPod("verify-running", func(p *v1.Pod) {
				p.Status.Phase = v1.PodRunning
			})},
			expectDeleted: false,
		},
		{
			name: "only a terminating pod: scale-down in progress, delete",
			pods: []*v1.Pod{ownedPod("verify-terminating", func(p *v1.Pod) {
				p.DeletionTimestamp = &now
			})},
			expectDeleted: true,
		},
		{
			name: "only terminal pods: delete",
			pods: []*v1.Pod{
				ownedPod("verify-succeeded", func(p *v1.Pod) { p.Status.Phase = v1.PodSucceeded }),
				ownedPod("verify-failed", func(p *v1.Pod) { p.Status.Phase = v1.PodFailed }),
			},
			expectDeleted: true,
		},
		{
			name: "pod matching the selector but controlled by another ReplicaSet: delete",
			pods: []*v1.Pod{ownedPod("verify-other", func(p *v1.Pod) {
				p.OwnerReferences[0].UID = types.UID("other-rs")
				p.OwnerReferences[0].Name = "verify-other"
			})},
			expectDeleted: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			c := newFakeController()
			existing := &scheduling.PodGroup{ObjectMeta: metav1.ObjectMeta{Name: pgName, Namespace: namespace}}
			if _, err := c.vcClient.SchedulingV1beta1().PodGroups(namespace).Create(context.TODO(), existing, metav1.CreateOptions{}); err != nil {
				t.Fatalf("failed to create podgroup: %v", err)
			}
			for _, pod := range tc.pods {
				if err := c.podInformer.Informer().GetIndexer().Add(pod); err != nil {
					t.Fatalf("failed to seed pod %s: %v", pod.Name, err)
				}
			}

			c.addReplicaSet(rs)

			_, err := c.vcClient.SchedulingV1beta1().PodGroups(namespace).Get(context.TODO(), pgName, metav1.GetOptions{})
			deleted := apierrors.IsNotFound(err)
			if err != nil && !deleted {
				t.Fatalf("unexpected error getting podgroup: %v", err)
			}
			if deleted != tc.expectDeleted {
				t.Errorf("expected deleted=%v, got deleted=%v", tc.expectDeleted, deleted)
			}
		})
	}
}

// TestCreateNormalPodPGIfNotExist_RecreatesPodGroupDeletedDuringAnnotation
// simulates a ReplicaSet handler deleting the PodGroup between its creation and
// the pod annotation patch; the pod must not end up annotated to a missing
// PodGroup.
func TestCreateNormalPodPGIfNotExist_RecreatesPodGroupDeletedDuringAnnotation(t *testing.T) {
	namespace := "test"
	c := newFakeController()

	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "verify-7d48f9c794-pps5w",
			Namespace: namespace,
			UID:       types.UID("9e0857f9-0000-0000-0000-000000000002"),
		},
		Spec: v1.PodSpec{SchedulerName: "volcano"},
	}
	pgName := generatePodGroupName(pod)
	if _, err := c.kubeClient.CoreV1().Pods(namespace).Create(context.TODO(), pod, metav1.CreateOptions{}); err != nil {
		t.Fatalf("failed to create pod: %v", err)
	}

	deletes := 0
	c.kubeClient.(*kubeclient.Clientset).PrependReactor("patch", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if err := c.vcClient.SchedulingV1beta1().PodGroups(namespace).Delete(context.TODO(), pgName, metav1.DeleteOptions{}); err != nil {
			t.Fatalf("racing delete of podgroup failed: %v", err)
		}
		deletes++
		return false, nil, nil
	})

	if err := c.createNormalPodPGIfNotExist(pod); err != nil {
		t.Fatalf("createNormalPodPGIfNotExist: %v", err)
	}
	if deletes != 1 {
		t.Fatalf("expected the racing delete to run once, ran %d times", deletes)
	}

	pg, err := c.vcClient.SchedulingV1beta1().PodGroups(namespace).Get(context.TODO(), pgName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("podgroup %s must exist after the pod was annotated to it: %v", pgName, err)
	}
	if len(pg.OwnerReferences) != 1 || pg.OwnerReferences[0].UID != pod.UID {
		t.Errorf("recreated podgroup must be owned by the pod, got %+v", pg.OwnerReferences)
	}

	annotated, err := c.kubeClient.CoreV1().Pods(namespace).Get(context.TODO(), pod.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get pod: %v", err)
	}
	if got := annotated.Annotations[scheduling.KubeGroupNameAnnotationKey]; got != pgName {
		t.Errorf("expected pod annotated with %s, got %q", pgName, got)
	}
}

// TestCreateNormalPodPGIfNotExist_NoRecreateWhenPodGroupSurvives checks that
// the post-annotation re-check is a plain Get when nothing raced.
func TestCreateNormalPodPGIfNotExist_NoRecreateWhenPodGroupSurvives(t *testing.T) {
	namespace := "test"
	c := newFakeController()

	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "verify-7d48f9c794-fkhpb",
			Namespace: namespace,
			UID:       types.UID("9e0857f9-0000-0000-0000-000000000003"),
		},
		Spec: v1.PodSpec{SchedulerName: "volcano"},
	}
	if _, err := c.kubeClient.CoreV1().Pods(namespace).Create(context.TODO(), pod, metav1.CreateOptions{}); err != nil {
		t.Fatalf("failed to create pod: %v", err)
	}
	if err := c.createNormalPodPGIfNotExist(pod); err != nil {
		t.Fatalf("createNormalPodPGIfNotExist: %v", err)
	}

	creates := 0
	for _, action := range c.vcClient.(*vcclient.Clientset).Actions() {
		if action.Matches("create", "podgroups") {
			creates++
		}
	}
	if creates != 1 {
		t.Errorf("expected exactly one podgroup create, got %d", creates)
	}
}
