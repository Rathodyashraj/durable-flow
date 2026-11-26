package core

import (
	"fmt"
	"strings"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/sdk/converter"
)

// Version identifies one variant of a workflow-code change.
type Version int

// DefaultVersion is what GetVersion returns for runs that passed the change
// point before the change existed (their history has no marker).
const DefaultVersion Version = -1

// versionMarkerPrefix + changeID names the MarkerRecorded event of a change.
const versionMarkerPrefix = "Version/"

// GetVersion lets workflow code change while runs are in flight. The first
// call for changeID in a run decides the version and every later call (and
// every replay) returns the same one:
//
//   - history has a marker for changeID → the recorded version;
//   - replaying a workflow task that ran before the change existed (no
//     marker) → DefaultVersion, so old runs keep taking the old path;
//   - a new workflow task → maxSupported, recorded as a marker.
//
// A recorded version outside [minSupported, maxSupported] means this code
// can no longer run that history: the workflow task fails (and the run
// waits) instead of silently diverging.
func GetVersion(ctx Context, changeID string, minSupported, maxSupported Version) Version {
	st := stateOf(ctx)
	if v, ok := st.versions[changeID]; ok {
		return v
	}
	v, recorded := st.historyVersions[changeID]
	switch {
	case recorded:
	case st.replaying:
		v = DefaultVersion
	default:
		v = maxSupported
	}
	if v < minSupported || v > maxSupported {
		panic(fmt.Sprintf("GetVersion(%q): version %d is outside the supported range [%d, %d]", changeID, v, minSupported, maxSupported))
	}
	if v != DefaultVersion {
		details, err := converter.ToPayloads(st.dc, int(v))
		if err != nil {
			panic(err)
		}
		st.addCommand(&dfv1.Command{Attributes: &dfv1.Command_RecordMarker{RecordMarker: &dfv1.RecordMarkerCommand{
			MarkerName: versionMarkerPrefix + changeID, Details: map[string]*dfv1.Payloads{"version": details},
		}}})
	}
	st.versions[changeID] = v
	return v
}

// scanVersionMarkers records the versions found in events, so GetVersion can
// answer during replay before the marker's own position is reached (a
// marker is written after its workflow task completed).
func (st *workflowState) scanVersionMarkers(events []*dfv1.HistoryEvent) error {
	for _, ev := range events {
		m := ev.GetMarkerRecorded()
		if m == nil || !strings.HasPrefix(m.GetMarkerName(), versionMarkerPrefix) {
			continue
		}
		var v int
		p := m.GetDetails()["version"].GetPayloads()
		if len(p) != 1 {
			return taskErr(CauseBadHistory, fmt.Errorf("event %d: version marker without a version", ev.GetEventId()))
		}
		if err := st.dc.FromPayload(p[0], &v); err != nil {
			return taskErr(CauseBadHistory, fmt.Errorf("event %d: bad version marker: %w", ev.GetEventId(), err))
		}
		st.historyVersions[strings.TrimPrefix(m.GetMarkerName(), versionMarkerPrefix)] = Version(v)
	}
	return nil
}
