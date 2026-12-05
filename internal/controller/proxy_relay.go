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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
)

const (
	conditionPeersConnected = "PeersConnected"

	reasonRelayNamespaceMismatch = "RelayNamespaceMismatch"
	reasonRelayNotConfigured     = "RelayNotConfigured"

	// proxyRelayFinalizer keeps a relay Migration until its session is gone from the relay.
	proxyRelayFinalizer = "pgcopydb-operator.io/relay-session"
)

type relayLeg struct {
	Mode    string `json:"mode"`
	Address string `json:"address,omitempty"`
}

// relaySession is the body of PUT /v1/sessions/{id} on the relay admin endpoint.
type relaySession struct {
	SecretName string   `json:"secretName"`
	Channels   int32    `json:"channels"`
	Sender     relayLeg `json:"sender"`
	Receiver   relayLeg `json:"receiver"`
}

type relayStatus struct {
	Paired          int   `json:"paired"`
	Pairings        int64 `json:"pairings"`
	BytesToReceiver int64 `json:"bytesToReceiver"`
	BytesToSender   int64 `json:"bytesToSender"`
}

// relayClient is the admin endpoint of the relay of this install.
type relayClient interface {
	Put(ctx context.Context, id string, s relaySession) (relayStatus, error)
	Get(ctx context.Context, id string) (relayStatus, error)
	Delete(ctx context.Context, id string) error
}

var relayHTTP = &http.Client{Timeout: 10 * time.Second}

type httpRelay struct {
	base      string
	tokenFile string
}

func (h *httpRelay) Put(ctx context.Context, id string, s relaySession) (relayStatus, error) {
	var st relayStatus
	return st, h.do(ctx, http.MethodPut, id, s, &st, http.StatusOK)
}

func (h *httpRelay) Get(ctx context.Context, id string) (relayStatus, error) {
	var st relayStatus
	return st, h.do(ctx, http.MethodGet, id, nil, &st, http.StatusOK)
}

// Delete accepts 404: a relay that lost the session has nothing left to delete,
// and an error here would keep the Migration from going away.
func (h *httpRelay) Delete(ctx context.Context, id string) error {
	return h.do(ctx, http.MethodDelete, id, nil, nil, http.StatusNoContent, http.StatusNotFound)
}

// do reads the token on every call, so a rotated token needs no restart.
func (h *httpRelay) do(ctx context.Context, method, id string, body, out any, want ...int) error {
	token, err := os.ReadFile(h.tokenFile)
	if err != nil {
		return fmt.Errorf("relay token: %w", err)
	}
	var payload io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		payload = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, h.base+"/v1/sessions/"+url.PathEscape(id), payload)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	req.Header.Set("Content-Type", "application/json")
	resp, err := relayHTTP.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if !slices.Contains(want, resp.StatusCode) {
		detail, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("relay answered %s to %s: %s", resp.Status, method, strings.TrimSpace(string(detail)))
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

// reconcileProxyRelay registers the session at the relay on every pass and
// mirrors the answer. A relay Migration has no child and never completes.
func (r *MigrationReconciler) reconcileProxyRelay(ctx context.Context, m, base *v1beta1.Migration, cfg proxySettings) (ctrl.Result, error) {
	p := m.Spec.Proxy
	if !m.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.releaseProxyRelay(ctx, m, cfg)
	}
	// The relay reads the session Secret in its own namespace only.
	if cfg.namespace == "" || m.Namespace != cfg.namespace {
		return r.rejectProxy(ctx, m, base, reasonRelayNamespaceMismatch,
			fmt.Sprintf("a relay Migration must be in the namespace of the operator (%q)", cfg.namespace))
	}
	if cfg.relay == nil {
		return r.rejectProxy(ctx, m, base, reasonRelayNotConfigured, "this install has no relay: PGCOPYDB_RELAY_URL is not set on the manager")
	}
	if p.Peers == nil {
		return r.failProxy(ctx, m, base, reasonInvalidSpec, "proxy.peers is required for a relay")
	}
	if !controllerutil.ContainsFinalizer(m, proxyRelayFinalizer) {
		// Metadata-only patch, for the reason ensureFinalizer gives.
		before := m.DeepCopy()
		controllerutil.AddFinalizer(m, proxyRelayFinalizer)
		if err := r.Patch(ctx, m, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
			return ctrl.Result{}, err
		}
	}

	channels := p.Transfer.Channels
	if channels == 0 {
		channels = 4
	}
	if m.Status.Proxy == nil {
		m.Status.Proxy = &v1beta1.ProxyStatus{}
	}
	st := m.Status.Proxy
	st.SessionID = p.Session.ID
	r.setCondition(m, v1beta1.ConditionValidated, metav1.ConditionTrue, "SpecValid", "the proxy settings are valid")
	answer, err := cfg.relay.Put(ctx, p.Session.ID, relaySession{
		SecretName: p.Session.SecretRef.Name,
		Channels:   channels,
		Sender:     relayLeg(p.Peers.Sender),
		Receiver:   relayLeg(p.Peers.Receiver),
	})
	if err != nil {
		// Reported, not returned: the next pass asks again, and an error would only add a log line per pass.
		st.LastError = truncate(err.Error(), maxDetailLen)
		r.setCondition(m, conditionPeersConnected, metav1.ConditionUnknown, "RelayUnreachable", st.LastError)
		return ctrl.Result{RequeueAfter: pollInterval}, r.updateStatus(ctx, m, base)
	}
	paired := answer.Paired > 0
	m.Status.Phase = v1beta1.PhaseCloning
	st.LastError = ""
	st.BytesDone = answer.BytesToReceiver
	st.Peers = []v1beta1.ProxyPeerStatus{
		{Role: v1beta1.ProxyRoleSender, Connected: paired},
		{Role: v1beta1.ProxyRoleReceiver, Connected: paired},
	}
	if paired {
		r.setCondition(m, conditionPeersConnected, metav1.ConditionTrue, "Paired",
			fmt.Sprintf("the relay connects sender and receiver on %d channels", answer.Paired))
	} else {
		r.setCondition(m, conditionPeersConnected, metav1.ConditionFalse, "NotPaired", "the relay waits for the sender, the receiver or both")
	}
	return ctrl.Result{RequeueAfter: pollInterval}, r.updateStatus(ctx, m, base)
}

// releaseProxyRelay deletes the session at the relay, then lets the Migration go.
func (r *MigrationReconciler) releaseProxyRelay(ctx context.Context, m *v1beta1.Migration, cfg proxySettings) error {
	if !controllerutil.ContainsFinalizer(m, proxyRelayFinalizer) {
		return nil
	}
	// Without a relay there is no session left to delete.
	if cfg.relay != nil {
		if err := cfg.relay.Delete(ctx, m.Spec.Proxy.Session.ID); err != nil {
			return err
		}
	}
	before := m.DeepCopy()
	controllerutil.RemoveFinalizer(m, proxyRelayFinalizer)
	return r.Patch(ctx, m, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
}
