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

package platform

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	postCopyReasonRepoHostNotReady = "RepoHostNotReady"
	postCopyReasonUpgradingStanza  = "UpgradingStanza"
	postCopyReasonWaitingForStatus = "WaitingForStatus"
	postCopyReasonFullBackupFailed = "FullBackupFailed"

	// The hashes in the status of the upstream object. databaseInitSQL is also the name of the field in the spec of the cluster.
	postCopyUsersRevision = "usersRevision"
	postCopyInitSQL       = "databaseInitSQL"

	// postCopyLabelSession marks the full backup with the session that asked for it.
	postCopyLabelSession = "pgcopydb-operator.io/proxy-session"

	// A condition message is for a human: the end of a long command output is enough.
	postCopyOutputLimit = 1024
)

// postCopyObjects reads the cluster object and its upstream object, and waits while another session holds the cluster.
func (p *percona) postCopyObjects(ctx context.Context) (obj, up *unstructured.Unstructured, wait *Wait, err error) {
	if obj, _, err = p.describe(ctx, perconaClusterGVK); err != nil {
		return nil, nil, nil, err
	}
	if wait = p.claimed(obj); wait != nil {
		return nil, nil, wait, nil
	}
	up, err = p.upstream(ctx, obj)
	return obj, up, nil, err
}

// UpgradeStanza makes the stanza accept the system identifier of the copy and
// keeps the old backups. Until it is done every archive push fails, and no
// status of the cluster shows that: only pgbackrest check does.
func (p *percona) UpgradeStanza(ctx context.Context) (*Wait, error) {
	if p.Exec == nil {
		return nil, ErrNoExec
	}
	pods := &corev1.PodList{}
	if err := p.Reader.List(ctx, pods, client.InNamespace(p.Cluster.Namespace),
		client.MatchingLabels{labelCluster: p.Cluster.Name}, client.HasLabels{labelRepoHost}); err != nil {
		return nil, err
	}
	i := slices.IndexFunc(pods.Items, func(pod corev1.Pod) bool { return pod.Status.Phase == corev1.PodRunning })
	if i < 0 {
		return &Wait{postCopyReasonRepoHostNotReady, fmt.Sprintf(
			"no running pod in %s has the labels %s=%s and %s: the stanza is upgraded in the repository host of the cluster",
			p.Cluster.Namespace, labelCluster, p.Cluster.Name, labelRepoHost)}, nil
	}
	pod := pods.Items[i].Name
	// Both commands are safe to repeat. The check is the proof.
	for _, command := range []string{"stanza-upgrade", "check"} {
		argv := []string{"pgbackrest", "--stanza=" + stanza, command}
		if out, err := p.Exec.InContainer(ctx, p.Cluster.Namespace, pod, containerPGBackRest, argv); err != nil {
			return &Wait{postCopyReasonUpgradingStanza, fmt.Sprintf(
				"%q failed in container %s of pod %s, and the archive of the target does not work until it succeeds: %s",
				strings.Join(argv, " "), containerPGBackRest, pod, postCopyTail(string(out)+" "+err.Error()))}, nil
		}
	}
	return nil, nil
}

func postCopyTail(output string) string {
	output = strings.TrimSpace(output)
	if len(output) > postCopyOutputLimit {
		return "..." + output[len(output)-postCopyOutputLimit:]
	}
	return output
}

// ResetStatus removes the hashes by which the Percona operator decides that
// roles, passwords and init SQL are applied. It looks at these hashes and not
// at the database, so after the reset it does that work once more.
func (p *percona) ResetStatus(ctx context.Context) (*Wait, error) {
	_, up, wait, err := p.postCopyObjects(ctx)
	if wait != nil || err != nil {
		return wait, err
	}
	status := map[string]any{postCopyUsersRevision: nil, postCopyInitSQL: nil}
	// A null for a field that is not there would create its empty parent.
	if _, found, _ := unstructured.NestedFieldNoCopy(up.Object, "status", "proxy", "pgBouncer", "postgresRevision"); found {
		status["proxy"] = map[string]any{"pgBouncer": map[string]any{"postgresRevision": nil}}
	}
	if _, found, _ := unstructured.NestedFieldNoCopy(up.Object, "status", "monitoring", "exporterConfiguration"); found {
		status["monitoring"] = map[string]any{"exporterConfiguration": nil}
	}
	patch, err := json.Marshal(map[string]any{"status": status})
	if err != nil {
		return nil, err
	}
	return nil, p.Client.Status().Patch(ctx, up, client.RawPatch(types.MergePatchType, patch))
}

// StatusSettled waits until the Percona operator wrote the hashes again.
func (p *percona) StatusSettled(ctx context.Context) (*Wait, error) {
	obj, up, wait, err := p.postCopyObjects(ctx)
	if wait != nil || err != nil {
		return wait, err
	}
	var missing []string
	if revision, _, _ := unstructured.NestedString(up.Object, "status", postCopyUsersRevision); revision == "" {
		missing = append(missing, "status.usersRevision")
	}
	if name, _, _ := unstructured.NestedString(obj.Object, "spec", postCopyInitSQL, "name"); name != "" {
		if applied, _, _ := unstructured.NestedString(up.Object, "status", postCopyInitSQL); applied == "" {
			missing = append(missing, "status.databaseInitSQL")
		}
	}
	if len(missing) > 0 {
		return &Wait{postCopyReasonWaitingForStatus, fmt.Sprintf(
			"the Percona operator did not yet write %s of %s %s/%s (group %s): it applies the roles, the passwords and the init SQL "+
				"of the target manifest first. A database of spec.users[].databases that the copied data does not have blocks the roles",
			strings.Join(missing, " and "), up.GetKind(), up.GetNamespace(), up.GetName(), perconaUpstreamGVK.Group)}, nil
	}
	return nil, nil
}

// FullBackup creates the named full backup when it is missing, and waits for
// it. The object has no owner, so it stays when the Migration goes.
func (p *percona) FullBackup(ctx context.Context, name string) (*Wait, error) {
	backup := &unstructured.Unstructured{}
	backup.SetGroupVersionKind(perconaBackupGVK)
	err := p.Reader.Get(ctx, types.NamespacedName{Namespace: p.Cluster.Namespace, Name: name}, backup)
	if apierrors.IsNotFound(err) {
		return p.postCopyCreateBackup(ctx, backup, name)
	}
	if err != nil {
		return nil, err
	}
	ref := fmt.Sprintf("%s %s/%s", backup.GetKind(), backup.GetNamespace(), name)
	if owner, _, _ := unstructured.NestedString(backup.Object, "spec", "pgCluster"); owner != p.Cluster.Name {
		return &Wait{postCopyReasonFullBackupFailed, fmt.Sprintf(
			"%s is a backup of cluster %q, not of %q: delete or rename it, and the operator then creates its own", ref, owner, p.Cluster.Name)}, nil
	}
	// The object stays when its Migration goes, so one of an earlier copy can have this name. It holds the data from before this copy.
	if session := backup.GetLabels()[postCopyLabelSession]; session != p.Session {
		return &Wait{postCopyReasonFullBackupFailed, fmt.Sprintf(
			"%s carries the label %s=%q, so it is not the backup of proxy session %q and the copied data has no backup: "+
				"delete it, and the operator then creates its own", ref, postCopyLabelSession, session, p.Session)}, nil
	}
	switch state, _, _ := unstructured.NestedString(backup.Object, "status", "state"); state {
	case "Succeeded":
		return nil, nil
	case "Failed":
		return &Wait{postCopyReasonFullBackupFailed, fmt.Sprintf(
			"%s failed. The target runs with the copied data, but it has no backup of that data. "+
				"Read the log of the backup Job, then delete %s: the operator then creates it again", ref, ref)}, nil
	default:
		return &Wait{ReasonBackupRunning, fmt.Sprintf("%s is in state %q", ref, state)}, nil
	}
}

func (p *percona) postCopyCreateBackup(ctx context.Context, backup *unstructured.Unstructured, name string) (*Wait, error) {
	obj, _, wait, err := p.postCopyObjects(ctx)
	if wait != nil || err != nil {
		return wait, err
	}
	repos, _, _ := unstructured.NestedSlice(obj.Object, "spec", "backups", "pgbackrest", "repos")
	repo := ""
	if len(repos) > 0 {
		if first, ok := repos[0].(map[string]any); ok {
			repo, _ = first["name"].(string)
		}
	}
	if repo == "" {
		return &Wait{postCopyReasonFullBackupFailed, fmt.Sprintf(
			"%s %s/%s names no repository in spec.backups.pgbackrest.repos, so no full backup is possible",
			obj.GetKind(), obj.GetNamespace(), obj.GetName())}, nil
	}
	backup.SetNamespace(p.Cluster.Namespace)
	backup.SetName(name)
	backup.SetLabels(map[string]string{postCopyLabelSession: p.Session})
	backup.Object["spec"] = map[string]any{"pgCluster": p.Cluster.Name, "repoName": repo, "options": []any{"--type=full"}}
	if err := p.Client.Create(ctx, backup); err != nil {
		return nil, err
	}
	return &Wait{ReasonBackupRunning, fmt.Sprintf(
		"created %s %s/%s, a full backup of the copied data in repository %s", backup.GetKind(), p.Cluster.Namespace, name, repo)}, nil
}
