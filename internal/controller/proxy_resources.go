/*
Copyright 2026 pgcopydb-operator contributors.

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

package controller

import (
	"fmt"
	"strconv"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
)

const (
	labelProxyRole     = "pgcopydb-operator.io/proxy-role"
	labelProxyInstance = "pgcopydb-operator.io/proxy-instance"

	// proxyRoleWriter is the label value of a writer pod. Sender and receiver use their role.
	proxyRoleWriter = "writer"

	// proxyName is the subcommand of /manager, and the name of the port.
	proxyName = "proxy"

	proxyLinkPort   = 5432
	proxyWriterPort = 7000

	proxyKeysMount    = "/keys"
	proxyVolumesMount = "/volumes/"
	// The names of the pod volumes, of their mounts and of the roots of the copy.
	proxyVolumePGData = "pgdata"
	proxyVolumePGWAL  = "pgwal"
	// proxyRetryFor lets a helper outlive a relay restart or a peer that starts later.
	proxyRetryFor = "24h"

	flagSession = "--session"
	flagKeys    = "--keys"
)

// The values of proxyLayout.AcceptState, which are the values of --accept-state.
const (
	proxyAcceptShutDown           = "shut-down"
	proxyAcceptShutDownInRecovery = "shut-down-in-recovery"
)

// proxyLayout is what the helper Jobs of one sender or receiver copy.
// Platform manual fills it from spec.proxy.manual, a connector from its cluster object.
type proxyLayout struct {
	Volumes     *v1beta1.ProxyVolumes   // sender: the volumes to read
	Instances   []v1beta1.ProxyInstance // receiver: one writer per entry
	Exclude     []string                // sender: "volume:glob"
	WALFiles    string                  // sender: "" or a ProxyWALFiles value
	AcceptState string                  // sender: "" or a proxyAccept value
}

// manualProxyLayout copies spec.proxy.manual. It leaves AcceptState empty.
func manualProxyLayout(p *v1beta1.ProxySpec) proxyLayout {
	return proxyLayout{
		Volumes:   p.Manual.Volumes,
		Instances: p.Manual.Instances,
		Exclude:   p.Manual.Exclude,
		WALFiles:  p.Manual.WALFiles,
	}
}

// proxyJobName names the Job that ends the run: send for a sender, receive for a receiver.
func proxyJobName(m *v1beta1.Migration) string {
	if m.Spec.Proxy.Role == v1beta1.ProxyRoleSender {
		return m.Name + "-proxy-send"
	}
	return m.Name + "-proxy-receive"
}

func proxyWriterName(m *v1beta1.Migration, instance string) string {
	return m.Name + "-proxy-write-" + instance
}

func proxyServiceName(m *v1beta1.Migration) string { return m.Name + "-proxy" }

// proxyLabels identify the pods of one helper. They are also its Service selector.
func proxyLabels(m *v1beta1.Migration, role, instance string) map[string]string {
	l := labels(m)
	l[labelProxyRole] = role
	if instance != "" {
		l[labelProxyInstance] = instance
	}
	return l
}

// proxyVolumeArgs names the mounts and the directories. The WAL pair is absent
// when the WAL is in pg_wal in the data directory.
func proxyVolumeArgs(v v1beta1.ProxyVolumes) []string {
	args := []string{
		"--pgdata-volume", proxyVolumesMount + proxyVolumePGData,
		"--pgdata-directory", v.PGData.Directory,
	}
	if v.PGWAL != nil {
		args = append(args,
			"--pgwal-volume", proxyVolumesMount+proxyVolumePGWAL,
			"--pgwal-directory", v.PGWAL.Directory)
	}
	return args
}

func proxyLinkArgs(link *v1beta1.ProxyLink) []string {
	address := link.Address
	if link.Mode == v1beta1.ProxyLinkListen {
		address = ":" + strconv.Itoa(proxyLinkPort)
	}
	return []string{"--link-mode", link.Mode, "--link-address", address}
}

// buildProxyMainJob builds the send Job of a sender or the receive Job of a receiver.
func buildProxyMainJob(m *v1beta1.Migration, image string, layout proxyLayout) *batchv1.Job {
	p := m.Spec.Proxy
	if p.Role == v1beta1.ProxyRoleReceiver {
		args := append([]string{proxyName, "receive", flagSession, p.Session.ID, flagKeys, proxyKeysMount}, proxyLinkArgs(p.Link)...)
		for _, inst := range layout.Instances {
			args = append(args, "--writer",
				fmt.Sprintf("%s.%s.svc:%d", proxyWriterName(m, inst.Name), m.Namespace, proxyWriterPort))
		}
		args = append(args, "--retry-for", proxyRetryFor)
		return proxyJobSkeleton(m, image, proxyJobName(m), proxyLabels(m, p.Role, ""), args, nil, false)
	}
	channels := p.Transfer.Channels
	if channels == 0 {
		channels = 4
	}
	args := append([]string{proxyName, "send", flagSession, p.Session.ID, flagKeys, proxyKeysMount}, proxyLinkArgs(p.Link)...)
	args = append(args, "--channels", strconv.Itoa(int(channels)))
	args = append(args, proxyVolumeArgs(*layout.Volumes)...)
	// The helper selects the WAL itself unless it is told to take all of it.
	if layout.WALFiles == v1beta1.ProxyWALFilesAll {
		args = append(args, "--wal-files", layout.WALFiles)
	}
	if layout.AcceptState != "" {
		args = append(args, "--accept-state", layout.AcceptState)
	}
	for _, v := range layout.Exclude {
		args = append(args, "--exclude", v)
	}
	if p.Transfer.ChunkSize != nil {
		args = append(args, "--chunk-size", strconv.FormatInt(p.Transfer.ChunkSize.Value(), 10))
	}
	args = append(args, "--retry-for", proxyRetryFor)
	return proxyJobSkeleton(m, image, proxyJobName(m), proxyLabels(m, p.Role, ""), args, layout.Volumes, false)
}

func buildProxyWriterJob(m *v1beta1.Migration, image string, inst v1beta1.ProxyInstance) *batchv1.Job {
	p := m.Spec.Proxy
	args := append([]string{proxyName, "write", flagSession, p.Session.ID, flagKeys, proxyKeysMount,
		"--listen", ":" + strconv.Itoa(proxyWriterPort)}, proxyVolumeArgs(inst.Volumes)...)
	return proxyJobSkeleton(m, image, proxyWriterName(m, inst.Name), proxyLabels(m, proxyRoleWriter, inst.Name), args, &inst.Volumes, true)
}

// proxyJobSkeleton is the pod every helper runs in. Only a writer may write to
// its volumes: a sender mounts them read-only and sets no fsGroup, so the
// kubelet never changes the owner of a file of the source. volumes is nil for
// the receive Job, which holds no data volume.
func proxyJobSkeleton(
	m *v1beta1.Migration, image, name string, podLabels map[string]string, args []string, volumes *v1beta1.ProxyVolumes, write bool,
) *batchv1.Job {
	p := m.Spec.Proxy
	uid := ptr.Deref(p.RunAsUser, 26)
	podSecurity := &corev1.PodSecurityContext{
		RunAsNonRoot:   ptr.To(true),
		RunAsUser:      &uid,
		SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
	if write {
		podSecurity.FSGroup = &uid
		// A resumed copy has millions of files, and the default walks them all again.
		podSecurity.FSGroupChangePolicy = ptr.To(corev1.FSGroupChangeOnRootMismatch)
	}
	// keygen writes the writer material into the receiver directory.
	keysDir := v1beta1.ProxyRoleReceiver
	if p.Role == v1beta1.ProxyRoleSender {
		keysDir = v1beta1.ProxyRoleSender
	}
	podVolumes := []corev1.Volume{{
		Name:         "keys",
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: p.Session.SecretRef.Name}},
	}}
	mounts := []corev1.VolumeMount{{Name: "keys", MountPath: proxyKeysMount + "/" + keysDir, ReadOnly: true}}
	// mount puts a claim at /volumes/<name>. A claim that the pod has already gets
	// a second mount of its pod volume: a kubelet up to 1.34 never starts a pod
	// that names one claim in two pod volumes.
	mount := func(name string, v *v1beta1.ProxyVolume) {
		if v == nil {
			return
		}
		podVolume := name
		if name != proxyVolumePGData && v.ClaimName == volumes.PGData.ClaimName {
			podVolume = proxyVolumePGData
		} else {
			podVolumes = append(podVolumes, corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: v.ClaimName, ReadOnly: !write},
			}})
		}
		mounts = append(mounts, corev1.VolumeMount{Name: podVolume, MountPath: proxyVolumesMount + name, ReadOnly: !write})
	}
	if volumes != nil {
		mount(proxyVolumePGData, &volumes.PGData)
		mount(proxyVolumePGWAL, volumes.PGWAL)
	}
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: m.Namespace, Labels: podLabels},
		Spec: batchv1.JobSpec{
			// A new pod would start the copy again without a human looking at the failure.
			BackoffLimit: ptr.To(int32(0)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: podLabels},
				Spec: corev1.PodSpec{
					RestartPolicy:                corev1.RestartPolicyNever,
					AutomountServiceAccountToken: ptr.To(false),
					SecurityContext:              podSecurity,
					NodeSelector:                 m.Spec.Runner.NodeSelector,
					Tolerations:                  m.Spec.Runner.Tolerations,
					Volumes:                      podVolumes,
					Containers: []corev1.Container{{
						// The log reader of the manager asks for this container by name.
						Name:         workerContainer,
						Image:        image,
						Command:      []string{"/manager"},
						Args:         args,
						VolumeMounts: mounts,
						// A namespace with a memory quota rejects a pod that requests none.
						Resources: m.Spec.Runner.Resources,
						SecurityContext: &corev1.SecurityContext{
							AllowPrivilegeEscalation: ptr.To(false),
							ReadOnlyRootFilesystem:   ptr.To(true),
							Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
						},
					}},
				},
			},
		},
	}
}

// buildProxyLinkService builds the Service the relay dials to reach a listening helper.
func buildProxyLinkService(m *v1beta1.Migration) *corev1.Service {
	p := m.Spec.Proxy
	svc := proxyService(m, proxyServiceName(m), proxyLabels(m, p.Role, ""), proxyLinkPort)
	svc.Spec.Type = corev1.ServiceTypeClusterIP
	if s := p.Link.Service; s != nil {
		svc.Annotations = s.Annotations
		if s.Type != "" {
			svc.Spec.Type = s.Type
		}
		// The API server refuses source ranges on any other type.
		if svc.Spec.Type == corev1.ServiceTypeLoadBalancer {
			svc.Spec.LoadBalancerSourceRanges = s.LoadBalancerSourceRanges
		}
	}
	return svc
}

// buildProxyWriterService builds the headless Service that gives a writer a stable name.
func buildProxyWriterService(m *v1beta1.Migration, instance string) *corev1.Service {
	svc := proxyService(m, proxyWriterName(m, instance), proxyLabels(m, proxyRoleWriter, instance), proxyWriterPort)
	svc.Spec.ClusterIP = corev1.ClusterIPNone
	return svc
}

func proxyService(m *v1beta1.Migration, name string, selector map[string]string, port int32) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: m.Namespace, Labels: selector},
		Spec: corev1.ServiceSpec{
			Selector: selector,
			Ports:    []corev1.ServicePort{{Name: proxyName, Port: port, TargetPort: intstr.FromInt32(port), Protocol: corev1.ProtocolTCP}},
		},
	}
}
