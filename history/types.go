package history

import (
	"time"

	"metricferry/aggregate"
	"metricferry/delta"
	"metricferry/identity"
	"metricferry/sampler"
)

const CurrentSchema = 2

// CaliberState summarizes, for one clock caliber, how the checkpoint's delta
// frontiers were adjudicated. Both the legacy v1 millisecond caliber and the
// anchored v2 caliber are recorded so a recovery can prove it replays against
// the same adjudicated clock state instead of re-deriving it.
type CaliberState struct {
	Format         sampler.ClockFormat `json:"format"`
	Frontiers      int                 `json:"frontiers"`
	CalibrationVer uint64              `json:"calibration_version"`
}

type Checkpoint struct {
	Schema          int                     `json:"schema"`
	Revision        uint64                  `json:"revision"`
	CreatedAt       time.Time               `json:"created_at"`
	CommittedOffset int64                   `json:"committed_offset"`
	CommittedSeq    uint64                  `json:"committed_sequence"`
	Identity        identity.Snapshot       `json:"identity"`
	Receiver        []sampler.BatchFrontier `json:"receiver_frontiers"`
	Delta           []delta.Frontier        `json:"delta_frontiers"`
	Aggregate       aggregate.Snapshot      `json:"aggregate"`
	ClockAnchors    []sampler.ClockAnchor   `json:"clock_anchors"`
	// ClockVersion is the adjudicated clock-set revision at checkpoint time;
	// recovery refuses a checkpoint whose anchors restore a different one.
	ClockVersion   uint64         `json:"clock_version,omitempty"`
	Calibers       []CaliberState `json:"clock_calibers,omitempty"`
	RetentionStart time.Time      `json:"retention_start"`
	LastMigration  string         `json:"last_migration,omitempty"`
	SourceManifest string         `json:"source_manifest,omitempty"`
}

type RecoveryReport struct {
	CheckpointRevision uint64   `json:"checkpoint_revision"`
	CheckpointOffset   int64    `json:"checkpoint_offset"`
	ValidLogBytes      int64    `json:"valid_log_bytes"`
	FramesRead         int      `json:"frames_read"`
	FramesApplied      int      `json:"frames_applied"`
	DuplicateFrames    int      `json:"duplicate_frames"`
	Quarantined        int      `json:"quarantined"`
	Warnings           []string `json:"warnings,omitempty"`
}

type V1Sample struct {
	Node           string `json:"node"`
	ContainerName  string `json:"container_name"`
	PodName        string `json:"pod_name"`
	ControllerName string `json:"controller_name"`
	ObservedMillis int64  `json:"observed_millis"`
	CPUUsageMicros uint64 `json:"cpu_usage_micros"`
	MemoryBytes    uint64 `json:"memory_bytes"`
	Sequence       uint64 `json:"sequence"`
}

type MigrationRecord struct {
	SourceLine int                   `json:"source_line"`
	State      string                `json:"state"`
	Reason     string                `json:"reason,omitempty"`
	Instance   *identity.InstanceKey `json:"instance,omitempty"`
	Sample     *sampler.RawSample    `json:"sample,omitempty"`
}

type MigrationReport struct {
	Source      string            `json:"source"`
	GeneratedAt time.Time         `json:"generated_at"`
	Read        int               `json:"read"`
	Migrated    int               `json:"migrated"`
	Quarantined int               `json:"quarantined"`
	Records     []MigrationRecord `json:"records"`
}
