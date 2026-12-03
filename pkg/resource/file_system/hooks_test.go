// Copyright Amazon.com Inc. or its affiliates. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"). You may
// not use this file except in compliance with the License. A copy of the
// License is located at
//
//     http://aws.amazon.com/apache2.0/
//
// or in the "license" file accompanying this file. This file is distributed
// on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
// express or implied. See the License for the specific language governing
// permissions and limitations under the License.

package file_system

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"

	ackv1alpha1 "github.com/aws-controllers-k8s/runtime/apis/core/v1alpha1"
	ackcompare "github.com/aws-controllers-k8s/runtime/pkg/compare"
	ackerr "github.com/aws-controllers-k8s/runtime/pkg/errors"
	"github.com/aws/aws-sdk-go-v2/aws"
	svcsdk "github.com/aws/aws-sdk-go-v2/service/fsx"
	svcsdktypes "github.com/aws/aws-sdk-go-v2/service/fsx/types"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	svcapitypes "github.com/aws-controllers-k8s/fsx-controller/apis/v1alpha1"
)

// deltaAt builds a Delta containing exactly the supplied field paths. The
// before/after values are irrelevant: every consumer in hooks.go only asks the
// delta *whether* a path differs and then reads the value from the Spec.
func deltaAt(paths ...string) *ackcompare.Delta {
	delta := ackcompare.NewDelta()
	for _, p := range paths {
		delta.Add(p, nil, nil)
	}
	return delta
}

// newResource wraps a FileSystemSpec in the package's resource type, giving it
// a Status.ID so newUpdateRequestPayload has an ID to send.
func newResource(spec svcapitypes.FileSystemSpec) *resource {
	return &resource{
		ko: &svcapitypes.FileSystem{
			Spec: spec,
			Status: svcapitypes.FileSystemStatus{
				ID: aws.String("fs-0123456789abcdef0"),
			},
		},
	}
}

func TestRouteTableIDsDelta(t *testing.T) {
	strs := func(ss ...string) []*string {
		out := make([]*string, 0, len(ss))
		for _, s := range ss {
			out = append(out, aws.String(s))
		}
		return out
	}

	tests := []struct {
		name       string
		desired    []*string
		latest     []*string
		wantAdd    []string
		wantRemove []string
	}{
		{
			name:    "no-op: identical",
			desired: strs("rtb-1", "rtb-2"),
			latest:  strs("rtb-1", "rtb-2"),
		},
		{
			name:    "no-op: identical but reordered",
			desired: strs("rtb-2", "rtb-1"),
			latest:  strs("rtb-1", "rtb-2"),
		},
		{
			name:    "no-op: both empty",
			desired: nil,
			latest:  nil,
		},
		{
			name:    "add only",
			desired: strs("rtb-1", "rtb-2"),
			latest:  strs("rtb-1"),
			wantAdd: []string{"rtb-2"},
		},
		{
			name:    "add to empty latest",
			desired: strs("rtb-1"),
			latest:  nil,
			wantAdd: []string{"rtb-1"},
		},
		{
			name:       "remove only",
			desired:    strs("rtb-1"),
			latest:     strs("rtb-1", "rtb-2"),
			wantRemove: []string{"rtb-2"},
		},
		{
			name:       "remove all",
			desired:    nil,
			latest:     strs("rtb-1", "rtb-2"),
			wantRemove: []string{"rtb-1", "rtb-2"},
		},
		{
			name:       "add and remove",
			desired:    strs("rtb-1", "rtb-3"),
			latest:     strs("rtb-1", "rtb-2"),
			wantAdd:    []string{"rtb-3"},
			wantRemove: []string{"rtb-2"},
		},
		{
			name:       "nil elements are skipped",
			desired:    []*string{nil, aws.String("rtb-3"), nil},
			latest:     []*string{aws.String("rtb-2"), nil},
			wantAdd:    []string{"rtb-3"},
			wantRemove: []string{"rtb-2"},
		},
		{
			name:    "only nil elements",
			desired: []*string{nil},
			latest:  []*string{nil},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			add, remove := routeTableIDsDelta(tt.desired, tt.latest)
			assertStrings(t, "add", add, tt.wantAdd)
			assertStrings(t, "remove", remove, tt.wantRemove)
		})
	}
}

func assertStrings(t *testing.T, label string, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: got %v, want %v", label, got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%s: got %v, want %v", label, got, want)
		}
	}
}

func TestInt32Converter(t *testing.T) {
	t.Run("nil input yields nil without error", func(t *testing.T) {
		conv := &int32Converter{}
		if got := conv.convert("Spec.X", nil); got != nil {
			t.Fatalf("got %v, want nil", *got)
		}
		if conv.err != nil {
			t.Fatalf("unexpected error: %v", conv.err)
		}
	})

	t.Run("in-range value is narrowed", func(t *testing.T) {
		conv := &int32Converter{}
		got := conv.convert("Spec.StorageCapacity", aws.Int64(1200))
		if got == nil || *got != 1200 {
			t.Fatalf("got %v, want 1200", got)
		}
		if conv.err != nil {
			t.Fatalf("unexpected error: %v", conv.err)
		}
	})

	t.Run("boundary values are accepted", func(t *testing.T) {
		conv := &int32Converter{}
		for _, v := range []int64{math.MaxInt32, math.MinInt32} {
			got := conv.convert("Spec.X", aws.Int64(v))
			if got == nil || int64(*got) != v {
				t.Fatalf("got %v, want %d", got, v)
			}
		}
		if conv.err != nil {
			t.Fatalf("unexpected error: %v", conv.err)
		}
	})

	t.Run("overflow records a terminal error", func(t *testing.T) {
		for _, v := range []int64{math.MaxInt32 + 1, math.MinInt32 - 1} {
			conv := &int32Converter{}
			if got := conv.convert("Spec.StorageCapacity", aws.Int64(v)); got != nil {
				t.Fatalf("got %v, want nil for out-of-range %d", *got, v)
			}
			if conv.err == nil {
				t.Fatalf("expected an error for out-of-range %d", v)
			}
			var terminal *ackerr.TerminalError
			if !errors.As(conv.err, &terminal) {
				t.Fatalf("expected a *ackerr.TerminalError, got %T: %v", conv.err, conv.err)
			}
		}
	})

	t.Run("short-circuits after the first failure", func(t *testing.T) {
		conv := &int32Converter{}
		_ = conv.convert("Spec.First", aws.Int64(math.MaxInt32+1))
		first := conv.err
		if first == nil {
			t.Fatal("expected an error from the first conversion")
		}
		// A subsequent, perfectly valid conversion must return nil and must not
		// overwrite the recorded error.
		if got := conv.convert("Spec.Second", aws.Int64(42)); got != nil {
			t.Fatalf("got %v, want nil after a prior failure", *got)
		}
		if conv.err != first {
			t.Fatalf("error was overwritten: got %v, want %v", conv.err, first)
		}
	})

	t.Run("terminal error surfaces from newUpdateRequestPayload", func(t *testing.T) {
		rm := &resourceManager{}
		desired := newResource(svcapitypes.FileSystemSpec{
			Type:            aws.String("LUSTRE"),
			StorageCapacity: aws.Int64(math.MaxInt32 + 1),
		})
		input, err := rm.newUpdateRequestPayload(
			context.Background(), desired, desired, deltaAt("Spec.StorageCapacity"),
		)
		if input != nil {
			t.Fatalf("got input %v, want nil", input)
		}
		var terminal *ackerr.TerminalError
		if !errors.As(err, &terminal) {
			t.Fatalf("expected a *ackerr.TerminalError, got %T: %v", err, err)
		}
	})
}

func TestNewUpdateRequestPayload(t *testing.T) {
	ctx := context.Background()
	rm := &resourceManager{}

	t.Run("lustre", func(t *testing.T) {
		desired := newResource(svcapitypes.FileSystemSpec{
			Type: aws.String("LUSTRE"),
			LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{
				WeeklyMaintenanceStartTime: aws.String("4:05:30"),
			},
		})
		input, err := rm.newUpdateRequestPayload(
			ctx, desired, desired,
			deltaAt("Spec.LustreConfiguration.WeeklyMaintenanceStartTime"),
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if input == nil {
			t.Fatal("expected a non-nil input")
		}
		if input.FileSystemId == nil || *input.FileSystemId != "fs-0123456789abcdef0" {
			t.Fatalf("unexpected FileSystemId: %v", input.FileSystemId)
		}
		if input.LustreConfiguration == nil {
			t.Fatal("expected LustreConfiguration to be built")
		}
		if got := aws.ToString(input.LustreConfiguration.WeeklyMaintenanceStartTime); got != "4:05:30" {
			t.Fatalf("got WeeklyMaintenanceStartTime %q, want %q", got, "4:05:30")
		}
		if input.OntapConfiguration != nil || input.OpenZFSConfiguration != nil ||
			input.WindowsConfiguration != nil {
			t.Fatal("expected only the Lustre sub-configuration to be built")
		}
	})

	t.Run("ontap translates RouteTableIDs into Add/Remove", func(t *testing.T) {
		desired := newResource(svcapitypes.FileSystemSpec{
			Type: aws.String("ONTAP"),
			OntapConfiguration: &svcapitypes.CreateFileSystemOntapConfiguration{
				RouteTableIDs:      []*string{aws.String("rtb-1"), aws.String("rtb-3")},
				ThroughputCapacity: aws.Int64(256),
			},
		})
		latest := newResource(svcapitypes.FileSystemSpec{
			Type: aws.String("ONTAP"),
			OntapConfiguration: &svcapitypes.CreateFileSystemOntapConfiguration{
				RouteTableIDs:      []*string{aws.String("rtb-1"), aws.String("rtb-2")},
				ThroughputCapacity: aws.Int64(128),
			},
		})
		input, err := rm.newUpdateRequestPayload(
			ctx, desired, latest,
			deltaAt(
				"Spec.OntapConfiguration.RouteTableIDs",
				"Spec.OntapConfiguration.ThroughputCapacity",
			),
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if input == nil || input.OntapConfiguration == nil {
			t.Fatal("expected OntapConfiguration to be built")
		}
		assertStrings(t, "AddRouteTableIds", input.OntapConfiguration.AddRouteTableIds, []string{"rtb-3"})
		assertStrings(t, "RemoveRouteTableIds", input.OntapConfiguration.RemoveRouteTableIds, []string{"rtb-2"})
		if got := aws.ToInt32(input.OntapConfiguration.ThroughputCapacity); got != 256 {
			t.Fatalf("got ThroughputCapacity %d, want 256", got)
		}
		if input.LustreConfiguration != nil || input.OpenZFSConfiguration != nil ||
			input.WindowsConfiguration != nil {
			t.Fatal("expected only the ONTAP sub-configuration to be built")
		}
	})

	t.Run("openzfs", func(t *testing.T) {
		desired := newResource(svcapitypes.FileSystemSpec{
			Type: aws.String("OPENZFS"),
			OpenZFSConfiguration: &svcapitypes.CreateFileSystemOpenZFSConfiguration{
				CopyTagsToVolumes: aws.Bool(true),
			},
		})
		input, err := rm.newUpdateRequestPayload(
			ctx, desired, desired,
			deltaAt("Spec.OpenZFSConfiguration.CopyTagsToVolumes"),
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if input == nil || input.OpenZFSConfiguration == nil {
			t.Fatal("expected OpenZFSConfiguration to be built")
		}
		if !aws.ToBool(input.OpenZFSConfiguration.CopyTagsToVolumes) {
			t.Fatal("expected CopyTagsToVolumes to be true")
		}
		if input.LustreConfiguration != nil || input.OntapConfiguration != nil ||
			input.WindowsConfiguration != nil {
			t.Fatal("expected only the OpenZFS sub-configuration to be built")
		}
	})

	t.Run("windows", func(t *testing.T) {
		desired := newResource(svcapitypes.FileSystemSpec{
			Type: aws.String("WINDOWS"),
			WindowsConfiguration: &svcapitypes.CreateFileSystemWindowsConfiguration{
				AutomaticBackupRetentionDays: aws.Int64(7),
			},
		})
		input, err := rm.newUpdateRequestPayload(
			ctx, desired, desired,
			deltaAt("Spec.WindowsConfiguration.AutomaticBackupRetentionDays"),
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if input == nil || input.WindowsConfiguration == nil {
			t.Fatal("expected WindowsConfiguration to be built")
		}
		if got := aws.ToInt32(input.WindowsConfiguration.AutomaticBackupRetentionDays); got != 7 {
			t.Fatalf("got AutomaticBackupRetentionDays %d, want 7", got)
		}
		if input.LustreConfiguration != nil || input.OntapConfiguration != nil ||
			input.OpenZFSConfiguration != nil {
			t.Fatal("expected only the Windows sub-configuration to be built")
		}
	})

	t.Run("top-level members", func(t *testing.T) {
		desired := newResource(svcapitypes.FileSystemSpec{
			Type:            aws.String("LUSTRE"),
			StorageCapacity: aws.Int64(2400),
			StorageType:     aws.String("SSD"),
			TypeVersion:     aws.String("2.15"),
			NetworkType:     aws.String("DUAL"),
		})
		input, err := rm.newUpdateRequestPayload(
			ctx, desired, desired,
			deltaAt(
				"Spec.StorageCapacity", "Spec.StorageType",
				"Spec.TypeVersion", "Spec.NetworkType",
			),
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if input == nil {
			t.Fatal("expected a non-nil input")
		}
		if got := aws.ToInt32(input.StorageCapacity); got != 2400 {
			t.Fatalf("got StorageCapacity %d, want 2400", got)
		}
		if string(input.StorageType) != "SSD" {
			t.Fatalf("got StorageType %q, want SSD", input.StorageType)
		}
		if got := aws.ToString(input.FileSystemTypeVersion); got != "2.15" {
			t.Fatalf("got FileSystemTypeVersion %q, want 2.15", got)
		}
		if string(input.NetworkType) != "DUAL" {
			t.Fatalf("got NetworkType %q, want DUAL", input.NetworkType)
		}
	})

	t.Run("delta with nothing UpdateFileSystem can act on yields (nil, nil)", func(t *testing.T) {
		desired := newResource(svcapitypes.FileSystemSpec{
			Type: aws.String("LUSTRE"),
			LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{
				WeeklyMaintenanceStartTime: aws.String("4:05:30"),
			},
			Tags: []*svcapitypes.Tag{{Key: aws.String("k"), Value: aws.String("v")}},
		})
		// Tags are handled by TagResource/UntagResource, and SubnetIDs is
		// immutable: neither is a member of UpdateFileSystem.
		input, err := rm.newUpdateRequestPayload(
			ctx, desired, desired, deltaAt("Spec.Tags", "Spec.SubnetIDs"),
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if input != nil {
			t.Fatalf("expected a nil input, got %+v", input)
		}
	})

	// A field removed from the spec produces no request: with nothing to assign,
	// the request would carry an empty per-type config, which FSx rejects with
	// MissingFileSystemConfiguration. customUpdateFileSystem turns that nil
	// payload into a terminal error -- see TestRejectUnexpressibleDelta.
	t.Run("removing fields from the spec builds no request", func(t *testing.T) {
		cases := []struct {
			name  string
			spec  svcapitypes.FileSystemSpec
			paths []string
		}{
			{
				name: "lustre numeric members cleared",
				spec: svcapitypes.FileSystemSpec{
					Type:                aws.String("LUSTRE"),
					LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{},
				},
				paths: []string{
					"Spec.LustreConfiguration.AutomaticBackupRetentionDays",
					"Spec.LustreConfiguration.PerUnitStorageThroughput",
					"Spec.LustreConfiguration.ThroughputCapacity",
				},
			},
			{
				name: "ontap numeric members cleared",
				spec: svcapitypes.FileSystemSpec{
					Type:               aws.String("ONTAP"),
					OntapConfiguration: &svcapitypes.CreateFileSystemOntapConfiguration{},
				},
				paths: []string{
					"Spec.OntapConfiguration.AutomaticBackupRetentionDays",
					"Spec.OntapConfiguration.HAPairs",
					"Spec.OntapConfiguration.ThroughputCapacity",
					"Spec.OntapConfiguration.ThroughputCapacityPerHAPair",
				},
			},
			{
				name: "openzfs numeric and boolean members cleared",
				spec: svcapitypes.FileSystemSpec{
					Type:                 aws.String("OPENZFS"),
					OpenZFSConfiguration: &svcapitypes.CreateFileSystemOpenZFSConfiguration{},
				},
				paths: []string{
					"Spec.OpenZFSConfiguration.AutomaticBackupRetentionDays",
					"Spec.OpenZFSConfiguration.CopyTagsToBackups",
					"Spec.OpenZFSConfiguration.CopyTagsToVolumes",
					"Spec.OpenZFSConfiguration.ThroughputCapacity",
				},
			},
			{
				name: "windows numeric members cleared",
				spec: svcapitypes.FileSystemSpec{
					Type:                 aws.String("WINDOWS"),
					WindowsConfiguration: &svcapitypes.CreateFileSystemWindowsConfiguration{},
				},
				paths: []string{
					"Spec.WindowsConfiguration.AutomaticBackupRetentionDays",
					"Spec.WindowsConfiguration.ThroughputCapacity",
				},
			},
			{
				name: "top-level StorageCapacity cleared",
				spec: svcapitypes.FileSystemSpec{
					Type: aws.String("LUSTRE"),
				},
				paths: []string{"Spec.StorageCapacity"},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				desired := newResource(tc.spec)
				input, err := rm.newUpdateRequestPayload(
					ctx, desired, desired, deltaAt(tc.paths...),
				)
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if input != nil {
					t.Fatalf("expected a nil input, got %+v", input)
				}
			})
		}
	})
}

// newAnnotatedResource builds a resource of the supplied file system type with
// the supplied annotations. A nil annotations map is left nil rather than being
// replaced with an empty map, so the "annotation absent" cases exercise the
// same nil path the runtime produces for a CR with no annotations at all.
func newAnnotatedResource(fileSystemType *string, annotations map[string]string) *resource {
	r := newResource(svcapitypes.FileSystemSpec{Type: fileSystemType})
	r.ko.ObjectMeta.Annotations = annotations
	return r
}

// skipFinalBackupAnnotation returns an annotation map setting the
// skip-final-backup annotation to the supplied raw value.
func skipFinalBackupAnnotation(value string) map[string]string {
	return map[string]string{svcapitypes.SkipFinalBackupAnnotation: value}
}

func TestSetDeleteFileSystemConfiguration(t *testing.T) {
	tests := []struct {
		name           string
		fileSystemType string
		annotations    map[string]string
		// wantSkip is the expected SkipFinalBackup on the per-type config the
		// file system type selects. nil means no config is sent at all, so
		// FSx's own per-type default applies.
		wantSkip *bool
	}{
		{name: "lustre, no annotation, FSx default", fileSystemType: "LUSTRE"},
		{name: "windows, no annotation, FSx default", fileSystemType: "WINDOWS"},
		{name: "openzfs, no annotation, FSx default", fileSystemType: "OPENZFS"},
		{
			name:           "unrelated annotations leave the FSx default",
			fileSystemType: "WINDOWS",
			annotations:    map[string]string{"example.com/other": "false"},
		},
		{
			name:           "lustre, annotation false",
			fileSystemType: "LUSTRE",
			annotations:    skipFinalBackupAnnotation("false"),
			wantSkip:       aws.Bool(false),
		},
		{
			name:           "windows, annotation true",
			fileSystemType: "WINDOWS",
			annotations:    skipFinalBackupAnnotation("true"),
			wantSkip:       aws.Bool(true),
		},
		{
			name:           "openzfs, annotation true",
			fileSystemType: "OPENZFS",
			annotations:    skipFinalBackupAnnotation("true"),
			wantSkip:       aws.Bool(true),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newAnnotatedResource(aws.String(tt.fileSystemType), tt.annotations)
			input := &svcsdk.DeleteFileSystemInput{}
			if err := setDeleteFileSystemConfiguration(r, input); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			// At most one per-type config, and only the matching one: a value
			// on the wrong config would be silently ignored by FSx.
			set := 0
			var got *bool
			if c := input.LustreConfiguration; c != nil {
				set++
				got = c.SkipFinalBackup
			}
			if c := input.WindowsConfiguration; c != nil {
				set++
				got = c.SkipFinalBackup
			}
			if c := input.OpenZFSConfiguration; c != nil {
				set++
				got = c.SkipFinalBackup
				if len(c.Options) != 0 {
					t.Errorf("Options = %v, want none without the annotation", c.Options)
				}
			}

			if tt.wantSkip == nil {
				if set != 0 {
					t.Fatalf("a delete configuration was sent with no annotation set: %+v", input)
				}
				return
			}
			if set != 1 {
				t.Fatalf("%d per-type configs set, want exactly 1", set)
			}
			if got == nil || *got != *tt.wantSkip {
				t.Errorf("SkipFinalBackup = %v, want %v", aws.ToBool(got), *tt.wantSkip)
			}
		})
	}
}

func TestSetDeleteFileSystemConfigurationOpenZFSOptions(t *testing.T) {
	r := newAnnotatedResource(aws.String("OPENZFS"), map[string]string{
		svcapitypes.OpenZFSDeleteOptionsAnnotation: "DELETE_CHILD_VOLUMES_AND_SNAPSHOTS",
	})
	input := &svcsdk.DeleteFileSystemInput{}
	if err := setDeleteFileSystemConfiguration(r, input); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	cfg := input.OpenZFSConfiguration
	if cfg == nil {
		t.Fatal("OpenZFSConfiguration was not set")
	}
	if len(cfg.Options) != 1 ||
		cfg.Options[0] != svcsdktypes.DeleteFileSystemOpenZFSOptionDeleteChildVolumesAndSnapshots {
		t.Errorf("Options = %v, want [DELETE_CHILD_VOLUMES_AND_SNAPSHOTS]", cfg.Options)
	}
	// Setting only the options must not also pin SkipFinalBackup.
	if cfg.SkipFinalBackup != nil {
		t.Errorf("SkipFinalBackup = %v, want unset", *cfg.SkipFinalBackup)
	}
}

// The OpenZFS options are meaningless for other types and must not leak into a
// request for them.
func TestSetDeleteFileSystemConfigurationOpenZFSOptionsIgnoredForOtherTypes(t *testing.T) {
	for _, fsType := range []string{"LUSTRE", "WINDOWS"} {
		t.Run(fsType, func(t *testing.T) {
			r := newAnnotatedResource(aws.String(fsType), map[string]string{
				svcapitypes.OpenZFSDeleteOptionsAnnotation: "DELETE_CHILD_VOLUMES_AND_SNAPSHOTS",
			})
			input := &svcsdk.DeleteFileSystemInput{}
			if err := setDeleteFileSystemConfiguration(r, input); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if input.OpenZFSConfiguration != nil {
				t.Error("OpenZFSConfiguration should not be set for " + fsType)
			}
		})
	}
}

func TestRestoreNonRoundTrippedSpecFields(t *testing.T) {
	desired := newResource(svcapitypes.FileSystemSpec{
		LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{
			// Set so that restoring it would be detectable: with this nil the
			// assertion below passes whether or not the hook copies it.
			AutoImportPolicy:      aws.String("NEW"),
			ExportPath:            aws.String("s3://bucket/export"),
			ImportPath:            aws.String("s3://bucket/import"),
			ImportedFileChunkSize: aws.Int64(2048),
		},
		OpenZFSConfiguration: &svcapitypes.CreateFileSystemOpenZFSConfiguration{
			RootVolumeConfiguration: &svcapitypes.OpenZFSCreateRootVolumeConfiguration{
				ReadOnly: aws.Bool(true),
			},
		},
		WindowsConfiguration: &svcapitypes.CreateFileSystemWindowsConfiguration{
			Aliases: []*string{aws.String("fs.example.com")},
			SelfManagedActiveDirectoryConfiguration: &svcapitypes.SelfManagedActiveDirectoryConfiguration{
				DomainName: aws.String("desired.example.com"),
				Password:   newSecretRef("default", "ad-creds", "password"),
			},
		},
		OntapConfiguration: &svcapitypes.CreateFileSystemOntapConfiguration{
			FsxAdminPassword: newSecretRef("default", "creds", "password"),
		},
	})

	// What the generated setters produce from a Describe response: create-only
	// members nil, but the AD attributes populated with the OBSERVED values.
	ko := &svcapitypes.FileSystem{
		Spec: svcapitypes.FileSystemSpec{
			LustreConfiguration:  &svcapitypes.CreateFileSystemLustreConfiguration{},
			OpenZFSConfiguration: &svcapitypes.CreateFileSystemOpenZFSConfiguration{},
			WindowsConfiguration: &svcapitypes.CreateFileSystemWindowsConfiguration{
				SelfManagedActiveDirectoryConfiguration: &svcapitypes.SelfManagedActiveDirectoryConfiguration{
					DomainName: aws.String("observed.example.com"),
				},
			},
			OntapConfiguration: &svcapitypes.CreateFileSystemOntapConfiguration{},
		},
	}

	restoreNonRoundTrippedSpecFields(desired, ko)

	// Nothing from LustreConfiguration may be restored: every member is
	// recovered with its observed value instead, so comparison stays honest.
	lc := ko.Spec.LustreConfiguration
	if lc.AutoImportPolicy != nil || lc.ExportPath != nil ||
		lc.ImportPath != nil || lc.ImportedFileChunkSize != nil {
		t.Errorf("LustreConfiguration members must not be restored, got %+v", lc)
	}
	if ko.Spec.OpenZFSConfiguration.RootVolumeConfiguration == nil {
		t.Error("RootVolumeConfiguration was not restored")
	}
	// Aliases are observable, so they are recovered from Describe rather than
	// restored from desired -- restoring would hide drift.
	if len(ko.Spec.WindowsConfiguration.Aliases) != 0 {
		t.Error("Aliases must not be restored from desired")
	}

	smad := ko.Spec.WindowsConfiguration.SelfManagedActiveDirectoryConfiguration
	// The write-only password must come across...
	if smad.Password == nil {
		t.Error("the self-managed AD password reference was not restored")
	}
	// ...but the observed AD values must survive, or edits to them are masked.
	if smad.DomainName == nil || *smad.DomainName != "observed.example.com" {
		t.Errorf(
			"DomainName = %v, want the observed value; restoring the whole AD block masks edits",
			smad.DomainName,
		)
	}
	if ko.Spec.OntapConfiguration.FsxAdminPassword == nil {
		t.Error("FsxAdminPassword secret reference was not restored")
	}
}

// TestRestoreLeavesMutableADFieldsComparable: an edit to a non-password AD field
// must still produce a delta after the restore hook has run.
func TestRestoreLeavesMutableADFieldsComparable(t *testing.T) {
	const path = "Spec.WindowsConfiguration.SelfManagedActiveDirectoryConfiguration.DomainName"

	smad := func(domain string, ref *ackv1alpha1.SecretKeyReference) svcapitypes.FileSystemSpec {
		return svcapitypes.FileSystemSpec{
			Type: aws.String("WINDOWS"),
			WindowsConfiguration: &svcapitypes.CreateFileSystemWindowsConfiguration{
				SelfManagedActiveDirectoryConfiguration: &svcapitypes.SelfManagedActiveDirectoryConfiguration{
					DomainName: aws.String(domain),
					Password:   ref,
				},
			},
		}
	}
	ref := newSecretRef("default", "ad-creds", "password")

	// User wants a new domain; AWS still reports the old one.
	desired := newResource(smad("new.example.com", ref))
	latestKO := &svcapitypes.FileSystem{Spec: smad("old.example.com", nil)}

	restoreNonRoundTrippedSpecFields(desired, latestKO)

	delta := ackcompare.NewDelta()
	a := desired
	b := &resource{ko: latestKO}
	// Mirror what the generated comparison does for this scalar.
	if *a.ko.Spec.WindowsConfiguration.SelfManagedActiveDirectoryConfiguration.DomainName !=
		*b.ko.Spec.WindowsConfiguration.SelfManagedActiveDirectoryConfiguration.DomainName {
		delta.Add(path, nil, nil)
	}
	if !delta.DifferentAt(path) {
		t.Fatal("a non-password AD edit was masked by the restore hook")
	}
	// And the password reference still made it across.
	if latestKO.Spec.WindowsConfiguration.SelfManagedActiveDirectoryConfiguration.Password == nil {
		t.Error("the password reference was dropped")
	}
}

func TestRecoverObservedLustreDataRepository(t *testing.T) {
	const fsID = "fs-0123456789abcdef0"
	resp := func(drc *svcsdktypes.DataRepositoryConfiguration) *svcsdk.DescribeFileSystemsOutput {
		return &svcsdk.DescribeFileSystemsOutput{
			FileSystems: []svcsdktypes.FileSystem{{
				FileSystemId: aws.String(fsID),
				LustreConfiguration: &svcsdktypes.LustreFileSystemConfiguration{
					DataRepositoryConfiguration: drc,
				},
			}},
		}
	}
	newKO := func() *svcapitypes.FileSystem {
		return &svcapitypes.FileSystem{
			Spec: svcapitypes.FileSystemSpec{
				LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{},
			},
			Status: svcapitypes.FileSystemStatus{ID: aws.String(fsID)},
		}
	}

	t.Run("declared members pick up observed values", func(t *testing.T) {
		desired := newResource(svcapitypes.FileSystemSpec{
			LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{
				AutoImportPolicy:      aws.String("NEW"),
				ImportPath:            aws.String("s3://bucket/declared-import"),
				ExportPath:            aws.String("s3://bucket/declared-export"),
				ImportedFileChunkSize: aws.Int64(1024),
			},
		})
		ko := newKO()
		recoverObservedLustreDataRepository(desired, resp(&svcsdktypes.DataRepositoryConfiguration{
			AutoImportPolicy:      svcsdktypes.AutoImportPolicyTypeNewChanged,
			ImportPath:            aws.String("s3://bucket/observed-import"),
			ExportPath:            aws.String("s3://bucket/observed-export"),
			ImportedFileChunkSize: aws.Int32(2048),
		}), ko)

		lc := ko.Spec.LustreConfiguration
		if lc.AutoImportPolicy == nil || *lc.AutoImportPolicy != "NEW_CHANGED" {
			t.Errorf("AutoImportPolicy = %v, want the observed NEW_CHANGED", lc.AutoImportPolicy)
		}
		if lc.ImportPath == nil || *lc.ImportPath != "s3://bucket/observed-import" {
			t.Errorf("ImportPath = %v, want the observed value", lc.ImportPath)
		}
		if lc.ExportPath == nil || *lc.ExportPath != "s3://bucket/observed-export" {
			t.Errorf("ExportPath = %v, want the observed value", lc.ExportPath)
		}
		if lc.ImportedFileChunkSize == nil || *lc.ImportedFileChunkSize != 2048 {
			t.Errorf("ImportedFileChunkSize = %v, want the observed 2048", lc.ImportedFileChunkSize)
		}
	})

	t.Run("undeclared members are left alone", func(t *testing.T) {
		// Writing AWS defaults into a Spec the user left empty would create a
		// delta and an UpdateFileSystem call nobody asked for.
		desired := newResource(svcapitypes.FileSystemSpec{
			LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{},
		})
		ko := newKO()
		recoverObservedLustreDataRepository(desired, resp(&svcsdktypes.DataRepositoryConfiguration{
			AutoImportPolicy:      svcsdktypes.AutoImportPolicyTypeNew,
			ImportPath:            aws.String("s3://bucket/observed"),
			ExportPath:            aws.String("s3://bucket/observed"),
			ImportedFileChunkSize: aws.Int32(2048),
		}), ko)
		lc := ko.Spec.LustreConfiguration
		if lc.AutoImportPolicy != nil || lc.ImportPath != nil ||
			lc.ExportPath != nil || lc.ImportedFileChunkSize != nil {
			t.Errorf("undeclared members were populated: %+v", lc)
		}
	})

	t.Run("nil safety and non-matching IDs", func(t *testing.T) {
		desired := newResource(svcapitypes.FileSystemSpec{
			LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{
				ImportPath: aws.String("s3://bucket/declared"),
			},
		})
		ko := newKO()
		ko.Status.ID = aws.String("fs-other")
		recoverObservedLustreDataRepository(desired, resp(&svcsdktypes.DataRepositoryConfiguration{
			ImportPath: aws.String("s3://bucket/observed"),
		}), ko)
		if ko.Spec.LustreConfiguration.ImportPath != nil {
			t.Error("must not copy from a different file system")
		}
		recoverObservedLustreDataRepository(nil, nil, nil)
		recoverObservedLustreDataRepository(desired, nil, newKO())
		recoverObservedLustreDataRepository(desired, resp(nil), newKO())
		recoverObservedLustreDataRepository(desired, &svcsdk.DescribeFileSystemsOutput{}, newKO())
	})
}

// TestRestoreLustreDataRepositoryFields covers the create path: the
// CreateFileSystem response nests these members under
// DataRepositoryConfiguration, so without the restore they would be erased from
// the CR.
func TestRestoreLustreDataRepositoryFields(t *testing.T) {
	desired := newResource(svcapitypes.FileSystemSpec{
		Type: aws.String("LUSTRE"),
		LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{
			AutoImportPolicy:      aws.String("NEW"),
			ExportPath:            aws.String("s3://bucket/export"),
			ImportPath:            aws.String("s3://bucket/import"),
			ImportedFileChunkSize: aws.Int64(2048),
		},
	})
	// What the generated create setters produce: the block exists, those four
	// members nil.
	ko := &svcapitypes.FileSystem{
		Spec: svcapitypes.FileSystemSpec{
			Type:                aws.String("LUSTRE"),
			LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{},
		},
	}

	restoreNonRoundTrippedSpecFields(desired, ko)
	restoreLustreDataRepositoryFields(desired, ko)
	lc := ko.Spec.LustreConfiguration
	if lc.AutoImportPolicy == nil || *lc.AutoImportPolicy != "NEW" {
		t.Error("AutoImportPolicy did not survive create")
	}
	if lc.ExportPath == nil || *lc.ExportPath != "s3://bucket/export" {
		t.Error("ExportPath did not survive create")
	}
	if lc.ImportPath == nil || *lc.ImportPath != "s3://bucket/import" {
		t.Error("ImportPath did not survive create")
	}
	if lc.ImportedFileChunkSize == nil || *lc.ImportedFileChunkSize != 2048 {
		t.Error("ImportedFileChunkSize did not survive create")
	}

	restoreLustreDataRepositoryFields(nil, nil)
	restoreLustreDataRepositoryFields(desired, &svcapitypes.FileSystem{})
}

func newSecretRef(ns, name, key string) *ackv1alpha1.SecretKeyReference {
	return &ackv1alpha1.SecretKeyReference{
		Key:             key,
		SecretReference: corev1.SecretReference{Namespace: ns, Name: name},
	}
}

// TestRejectUnexpressibleDelta: the update builders only assign members whose
// desired value is non-nil, so removing a previously set mutable field yields an
// empty request. Reporting success there would leave the CR diverged from FSx
// while Synced stayed True, and the delta would recur every resync.
func TestRejectUnexpressibleDelta(t *testing.T) {
	rm := &resourceManager{}
	ctx := context.Background()

	// Latest has a maintenance window; desired removed it.
	latest := newResource(svcapitypes.FileSystemSpec{
		Type: aws.String("LUSTRE"),
		LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{
			WeeklyMaintenanceStartTime: aws.String("2:03:00"),
		},
	})
	desired := newResource(svcapitypes.FileSystemSpec{
		Type:                aws.String("LUSTRE"),
		LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{},
	})
	desired.ko.Status = *latest.ko.Status.DeepCopy()

	const path = "Spec.LustreConfiguration.WeeklyMaintenanceStartTime"

	t.Run("the payload really is empty", func(t *testing.T) {
		input, err := rm.newUpdateRequestPayload(ctx, desired, latest, deltaAt(path))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if input != nil {
			t.Fatalf("expected a nil payload, got %+v", input)
		}
	})

	t.Run("customUpdateFileSystem rejects it", func(t *testing.T) {
		_, err := rm.customUpdateFileSystem(ctx, desired, latest, deltaAt(path))
		if err == nil {
			t.Fatal("a removal that cannot be expressed must not report success")
		}
		var terminal *ackerr.TerminalError
		if !errors.As(err, &terminal) {
			t.Errorf("error is %T, want *ackerr.TerminalError", err)
		}
		if !strings.Contains(err.Error(), path) {
			t.Errorf("error %q does not name the offending path", err.Error())
		}
	})

	t.Run("a tags-only delta is not rejected", func(t *testing.T) {
		// Tags are synced separately, so an empty UpdateFileSystem payload is
		// expected for a tags-only delta and must not hit the rejection path.
		// syncTags runs first and fails here for want of an ARN (no API client
		// in a unit test); the point is that the error is that, not the terminal
		// "cannot apply changes".
		tagsOnly := newResource(svcapitypes.FileSystemSpec{
			Type: aws.String("LUSTRE"),
		})
		tagsOnly.ko.Status = *latest.ko.Status.DeepCopy()
		_, err := rm.customUpdateFileSystem(ctx, tagsOnly, tagsOnly, deltaAt("Spec.Tags"))
		if err != nil && strings.Contains(err.Error(), "cannot apply changes") {
			t.Errorf("a tags-only delta must not be rejected: %v", err)
		}
		var terminal *ackerr.TerminalError
		if errors.As(err, &terminal) {
			t.Errorf("a tags-only delta must not produce a terminal error: %v", err)
		}
	})

	t.Run("an empty delta is a no-op success", func(t *testing.T) {
		out, err := rm.customUpdateFileSystem(
			ctx, latest, latest, ackcompare.NewDelta(),
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if out == nil {
			t.Fatal("expected the desired resource back")
		}
	})
}

// TestRejectUnexpressibleChangesBeforeSideEffects: a delta that mixes a
// supported change with an unsupported one must be rejected before anything is
// applied. Sending the supported half first would partially apply an
// irreversible change (a storage increase, a password rotation) and surface the
// rest only on the next reconcile.
func TestRejectUnexpressibleChangesBeforeSideEffects(t *testing.T) {
	rm := &resourceManager{}
	ctx := context.Background()

	// latest has both a maintenance window and a storage capacity; desired keeps
	// a larger capacity but drops the window.
	latest := newResource(svcapitypes.FileSystemSpec{
		Type:            aws.String("LUSTRE"),
		StorageCapacity: aws.Int64(1200),
		LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{
			WeeklyMaintenanceStartTime: aws.String("2:03:00"),
		},
	})
	desired := newResource(svcapitypes.FileSystemSpec{
		Type:                aws.String("LUSTRE"),
		StorageCapacity:     aws.Int64(2400),
		LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{},
	})
	desired.ko.Status = *latest.ko.Status.DeepCopy()

	const removed = "Spec.LustreConfiguration.WeeklyMaintenanceStartTime"
	const supported = "Spec.StorageCapacity"

	t.Run("the mixed payload is non-nil, so the nil check alone misses it", func(t *testing.T) {
		input, err := rm.newUpdateRequestPayload(
			ctx, desired, latest, deltaAt(supported, removed),
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if input == nil {
			t.Fatal("expected a non-nil payload for the supported half")
		}
		if input.StorageCapacity == nil {
			t.Error("the supported change should be present in the payload")
		}
	})

	t.Run("preflight rejects the mix", func(t *testing.T) {
		err := rm.rejectUnexpressibleChanges(
			ctx, desired, latest, deltaAt(supported, removed),
		)
		if err == nil {
			t.Fatal("a mixed delta must be rejected")
		}
		var terminal *ackerr.TerminalError
		if !errors.As(err, &terminal) {
			t.Errorf("error is %T, want *ackerr.TerminalError", err)
		}
		if !strings.Contains(err.Error(), removed) {
			t.Errorf("error %q does not name the unsupported path", err.Error())
		}
		if strings.Contains(err.Error(), supported) {
			t.Errorf("error %q should not blame the supported path", err.Error())
		}
	})

	t.Run("customUpdateFileSystem rejects before touching tags", func(t *testing.T) {
		// rm has no API client: reaching syncTags or UpdateFileSystem would
		// error differently (or panic), so a clean terminal error proves the
		// preflight ran first.
		_, err := rm.customUpdateFileSystem(
			ctx, desired, latest, deltaAt("Spec.Tags", supported, removed),
		)
		if err == nil {
			t.Fatal("expected rejection")
		}
		var terminal *ackerr.TerminalError
		if !errors.As(err, &terminal) {
			t.Fatalf("error is %T, want *ackerr.TerminalError: %v", err, err)
		}
		if !strings.Contains(err.Error(), removed) {
			t.Errorf("error %q does not name the unsupported path", err.Error())
		}
		// If tags had been synced first the failure would mention the ARN.
		if strings.Contains(err.Error(), "resource ARN") {
			t.Error("tags were synced before the preflight rejected the delta")
		}
	})

	t.Run("a fully supported delta passes preflight", func(t *testing.T) {
		ok := newResource(svcapitypes.FileSystemSpec{
			Type:            aws.String("LUSTRE"),
			StorageCapacity: aws.Int64(2400),
			LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{
				WeeklyMaintenanceStartTime: aws.String("4:05:30"),
			},
		})
		ok.ko.Status = *latest.ko.Status.DeepCopy()
		if err := rm.rejectUnexpressibleChanges(
			ctx, ok, latest, deltaAt(supported, "Spec.LustreConfiguration.WeeklyMaintenanceStartTime"),
		); err != nil {
			t.Errorf("unexpected rejection: %v", err)
		}
	})

	t.Run("a tags-only delta passes preflight", func(t *testing.T) {
		if err := rm.rejectUnexpressibleChanges(
			ctx, desired, latest, deltaAt("Spec.Tags"),
		); err != nil {
			t.Errorf("unexpected rejection: %v", err)
		}
	})
}

// TestPreflightAllowsBuilderSupportedAbsence: absence is how several updates are
// expressed. Removing every route table is an empty list, and the Lustre
// metadata and read-cache transitions away from USER_PROVISIONED require their
// sibling IOPS/SizeGiB to be omitted. None of these may be rejected.
func TestPreflightAllowsBuilderSupportedAbsence(t *testing.T) {
	rm := &resourceManager{}
	ctx := context.Background()

	t.Run("remove all ontap route tables", func(t *testing.T) {
		applied := svcapitypes.FileSystemSpec{
			Type: aws.String("ONTAP"),
			OntapConfiguration: &svcapitypes.CreateFileSystemOntapConfiguration{
				RouteTableIDs: []*string{aws.String("rtb-1"), aws.String("rtb-2")},
			},
		}
		latest := newResource(applied)
		desired := newResource(svcapitypes.FileSystemSpec{
			Type:               aws.String("ONTAP"),
			OntapConfiguration: &svcapitypes.CreateFileSystemOntapConfiguration{},
		})
		desired.ko.Status = *latest.ko.Status.DeepCopy()

		const path = "Spec.OntapConfiguration.RouteTableIDs"
		// The builder does express this: RemoveRouteTableIds carries both.
		input, err := rm.newUpdateRequestPayload(ctx, desired, latest, deltaAt(path))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if input == nil || len(input.OntapConfiguration.RemoveRouteTableIds) != 2 {
			t.Fatalf("expected both route tables in RemoveRouteTableIds, got %+v", input)
		}
		if err := rm.rejectUnexpressibleChanges(ctx, desired, latest, deltaAt(path)); err != nil {
			t.Errorf("remove-all must not be rejected: %v", err)
		}
	})

	t.Run("remove all openzfs route tables", func(t *testing.T) {
		applied := svcapitypes.FileSystemSpec{
			Type: aws.String("OPENZFS"),
			OpenZFSConfiguration: &svcapitypes.CreateFileSystemOpenZFSConfiguration{
				RouteTableIDs: []*string{aws.String("rtb-1")},
			},
		}
		latest := newResource(applied)
		desired := newResource(svcapitypes.FileSystemSpec{
			Type:                 aws.String("OPENZFS"),
			OpenZFSConfiguration: &svcapitypes.CreateFileSystemOpenZFSConfiguration{},
		})
		desired.ko.Status = *latest.ko.Status.DeepCopy()
		if err := rm.rejectUnexpressibleChanges(
			ctx, desired, latest, deltaAt("Spec.OpenZFSConfiguration.RouteTableIDs"),
		); err != nil {
			t.Errorf("remove-all must not be rejected: %v", err)
		}
	})

	t.Run("lustre metadata USER_PROVISIONED to AUTOMATIC omits IOPS", func(t *testing.T) {
		applied := svcapitypes.FileSystemSpec{
			Type: aws.String("LUSTRE"),
			LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{
				MetadataConfiguration: &svcapitypes.CreateFileSystemLustreMetadataConfiguration{
					Mode: aws.String("USER_PROVISIONED"),
					IOPS: aws.Int64(1500),
				},
			},
		}
		latest := newResource(applied)
		// Mode flips to AUTOMATIC and IOPS must be omitted.
		desired := newResource(svcapitypes.FileSystemSpec{
			Type: aws.String("LUSTRE"),
			LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{
				MetadataConfiguration: &svcapitypes.CreateFileSystemLustreMetadataConfiguration{
					Mode: aws.String("AUTOMATIC"),
				},
			},
		})
		desired.ko.Status = *latest.ko.Status.DeepCopy()

		// The generated delta includes the now-absent sibling.
		delta := deltaAt(
			"Spec.LustreConfiguration.MetadataConfiguration.Mode",
			"Spec.LustreConfiguration.MetadataConfiguration.IOPS",
		)
		if err := rm.rejectUnexpressibleChanges(ctx, desired, latest, delta); err != nil {
			t.Errorf("a valid mode transition must not be rejected: %v", err)
		}
	})

	t.Run("lustre read cache away from USER_PROVISIONED omits SizeGiB", func(t *testing.T) {
		applied := svcapitypes.FileSystemSpec{
			Type: aws.String("LUSTRE"),
			LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{
				DataReadCacheConfiguration: &svcapitypes.LustreReadCacheConfiguration{
					SizingMode: aws.String("USER_PROVISIONED"),
					SizeGiB:    aws.Int64(256),
				},
			},
		}
		latest := newResource(applied)
		desired := newResource(svcapitypes.FileSystemSpec{
			Type: aws.String("LUSTRE"),
			LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{
				DataReadCacheConfiguration: &svcapitypes.LustreReadCacheConfiguration{
					SizingMode: aws.String("NO_CACHE"),
				},
			},
		})
		desired.ko.Status = *latest.ko.Status.DeepCopy()
		delta := deltaAt(
			"Spec.LustreConfiguration.DataReadCacheConfiguration.SizingMode",
			"Spec.LustreConfiguration.DataReadCacheConfiguration.SizeGiB",
		)
		if err := rm.rejectUnexpressibleChanges(ctx, desired, latest, delta); err != nil {
			t.Errorf("a valid sizing-mode transition must not be rejected: %v", err)
		}
	})
}

// TestRequestCarriesPath pins the check that decides whether an update
// converges: UpdateFileSystem overwrites only the members a request sets, so a
// change the request does not carry is discarded and the delta recurs forever.
func TestRequestCarriesPath(t *testing.T) {
	input := &svcsdk.UpdateFileSystemInput{
		FileSystemId: aws.String("fs-0123456789abcdef0"),
		// 0 is a meaningful value, not an absence: it disables automatic backups.
		LustreConfiguration: &svcsdktypes.UpdateFileSystemLustreConfiguration{
			AutomaticBackupRetentionDays: aws.Int32(0),
			DataCompressionType:          svcsdktypes.DataCompressionTypeLz4,
			LogConfiguration: &svcsdktypes.LustreLogCreateConfiguration{
				Destination: aws.String("arn:aws:logs:us-west-2:1234:log-group:/aws/fsx/x"),
			},
		},
		WindowsConfiguration: &svcsdktypes.UpdateFileSystemWindowsConfiguration{
			SelfManagedActiveDirectoryConfiguration: &svcsdktypes.SelfManagedActiveDirectoryConfigurationUpdates{
				UserName: aws.String("svc"),
			},
		},
		OntapConfiguration: &svcsdktypes.UpdateFileSystemOntapConfiguration{
			RemoveRouteTableIds: []string{"rtb-1", "rtb-2"},
			DiskIopsConfiguration: &svcsdktypes.DiskIopsConfiguration{
				Iops: aws.Int64(3000),
			},
		},
		OpenZFSConfiguration: &svcsdktypes.UpdateFileSystemOpenZFSConfiguration{
			ThroughputCapacity: aws.Int32(160),
		},
	}

	cases := []struct {
		path    string
		carried bool
		known   bool
	}{
		// A non-nil pointer counts even when it addresses the zero value.
		{"Spec.LustreConfiguration.AutomaticBackupRetentionDays", true, true},
		// Enums are not pointers, so presence reads as non-empty.
		{"Spec.LustreConfiguration.DataCompressionType", true, true},
		{"Spec.LustreConfiguration.LogConfiguration.Destination", true, true},
		// The removed leaf inside a struct the builder still produced.
		{"Spec.LustreConfiguration.LogConfiguration.Level", false, true},
		// The reviewer's case: the AD block survives, the OU does not.
		{"Spec.WindowsConfiguration.SelfManagedActiveDirectoryConfiguration.UserName", true, true},
		{"Spec.WindowsConfiguration.SelfManagedActiveDirectoryConfiguration." +
			"OrganizationalUnitDistinguishedName", false, true},
		// Spec-to-SDK member renames.
		{"Spec.OntapConfiguration.DiskIOPSConfiguration.IOPS", true, true},
		{"Spec.WindowsConfiguration.SelfManagedActiveDirectoryConfiguration.DNSIPs", false, true},
		// RouteTableIDs has no single counterpart; a removal is carried by
		// RemoveRouteTableIds.
		{"Spec.OntapConfiguration.RouteTableIDs", true, true},
		{"Spec.OpenZFSConfiguration.RouteTableIDs", false, true},
		// An absent enclosing struct cannot carry anything.
		{"Spec.WindowsConfiguration.FsrmConfiguration.FsrmServiceEnabled", false, true},
		// Paths with no counterpart at all are left to the payload probe.
		{"Spec.WindowsConfiguration.Aliases", false, false},
		{"Spec.SubnetIDs", false, false},
		{"Spec.LustreConfiguration.LogConfiguration.Level.Nested", false, false},
		{"Spec", false, false},
		{"LustreConfiguration.DataCompressionType", false, false},
	}
	for _, tc := range cases {
		t.Run(tc.path, func(t *testing.T) {
			carried, known := requestCarriesPath(input, tc.path)
			if carried != tc.carried || known != tc.known {
				t.Errorf("got (carried=%v, known=%v), want (carried=%v, known=%v)",
					carried, known, tc.carried, tc.known)
			}
		})
	}

	if _, known := requestCarriesPath(nil, "Spec.StorageCapacity"); known {
		t.Error("a nil request must report unknown")
	}

	// An explicitly empty list is a value, not an absence: the smithy serializers
	// gate on `v == nil`, so a non-nil empty slice is written as an explicit [].
	empty := &svcsdk.UpdateFileSystemInput{
		LustreConfiguration: &svcsdktypes.UpdateFileSystemLustreConfiguration{
			RootSquashConfiguration: &svcsdktypes.LustreRootSquashConfiguration{
				NoSquashNids: []string{},
			},
		},
	}
	const nidsPath = "Spec.LustreConfiguration.RootSquashConfiguration.NoSquashNids"
	if carried, known := requestCarriesPath(empty, nidsPath); !known || !carried {
		t.Errorf("an explicit empty list must count as carried: got (carried=%v, known=%v)",
			carried, known)
	}
	// A nil list is the absence, and must not.
	omitted := &svcsdk.UpdateFileSystemInput{
		LustreConfiguration: &svcsdktypes.UpdateFileSystemLustreConfiguration{
			RootSquashConfiguration: &svcsdktypes.LustreRootSquashConfiguration{
				RootSquash: aws.String("65534:65534"),
			},
		},
	}
	if carried, known := requestCarriesPath(omitted, nidsPath); !known || carried {
		t.Errorf("a nil list must not count as carried: got (carried=%v, known=%v)",
			carried, known)
	}
}

// TestPreflightAllowsExplicitEmptyList: the Lustre guide documents
// NoSquashNids=[] as the way to remove every root-squash client exception, so
// emptying a non-empty list must reach FSx rather than being rejected.
func TestPreflightAllowsExplicitEmptyList(t *testing.T) {
	rm := &resourceManager{}
	ctx := context.Background()

	applied := svcapitypes.FileSystemSpec{
		Type: aws.String("LUSTRE"),
		LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{
			RootSquashConfiguration: &svcapitypes.LustreRootSquashConfiguration{
				RootSquash:   aws.String("65534:65534"),
				NoSquashNids: []*string{aws.String("10.0.1.6@tcp"), aws.String("10.0.1.7@tcp")},
			},
		},
	}
	latest := newResource(applied)
	desired := newResource(svcapitypes.FileSystemSpec{
		Type: aws.String("LUSTRE"),
		LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{
			RootSquashConfiguration: &svcapitypes.LustreRootSquashConfiguration{
				RootSquash: aws.String("65534:65534"),
				// Explicitly empty, not omitted -- `noSquashNids: []` in the CR.
				NoSquashNids: []*string{},
			},
		},
	})
	desired.ko.Status = *latest.ko.Status.DeepCopy()

	const path = "Spec.LustreConfiguration.RootSquashConfiguration.NoSquashNids"
	input, err := rm.newUpdateRequestPayload(ctx, desired, latest, deltaAt(path))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// The premise: the request carries an explicit empty list, which the SDK
	// serializes as [] because it is non-nil.
	if input == nil || input.LustreConfiguration == nil ||
		input.LustreConfiguration.RootSquashConfiguration == nil {
		t.Fatalf("expected a root squash payload, got %+v", input)
	}
	nids := input.LustreConfiguration.RootSquashConfiguration.NoSquashNids
	if nids == nil {
		t.Fatal("NoSquashNids must be non-nil so the SDK writes an explicit []")
	}
	if len(nids) != 0 {
		t.Fatalf("NoSquashNids should be empty, got %v", nids)
	}

	if err := rm.rejectUnexpressibleChanges(ctx, desired, latest, deltaAt(path)); err != nil {
		t.Errorf("emptying NoSquashNids is a documented operation and must not be rejected: %v", err)
	}
}

// TestPreflightLeavesValidationToFSx pins that the preflight only asks whether
// a change is carried, not whether the request is valid. An emptied DnsIps is
// carried as an explicit [] -- below the model's current minimum of 1 -- and is
// left to FSx to accept or reject, so the controller never becomes stricter
// than the API if that minimum is relaxed.
func TestPreflightLeavesValidationToFSx(t *testing.T) {
	rm := &resourceManager{}
	ctx := context.Background()
	const path = "Spec.WindowsConfiguration.SelfManagedActiveDirectoryConfiguration.DNSIPs"

	latest := newResource(svcapitypes.FileSystemSpec{
		Type: aws.String("WINDOWS"),
		WindowsConfiguration: &svcapitypes.CreateFileSystemWindowsConfiguration{
			SelfManagedActiveDirectoryConfiguration: &svcapitypes.SelfManagedActiveDirectoryConfiguration{
				DNSIPs: []*string{aws.String("10.0.0.1")},
			},
		},
	})
	desired := newResource(svcapitypes.FileSystemSpec{
		Type: aws.String("WINDOWS"),
		WindowsConfiguration: &svcapitypes.CreateFileSystemWindowsConfiguration{
			SelfManagedActiveDirectoryConfiguration: &svcapitypes.SelfManagedActiveDirectoryConfiguration{
				DNSIPs: []*string{},
			},
		},
	})

	if err := rm.rejectUnexpressibleChanges(ctx, desired, latest, deltaAt(path)); err != nil {
		t.Errorf("an emptied DnsIps is carried and must be left to FSx: %v", err)
	}
}

// TestRejectUncarriedNestedChanges covers removals the required-member check
// cannot see: the request is built, no required member is missing, and yet the
// change is not carried, so FSx retains the old value and the delta recurs.
func TestRejectUncarriedNestedChanges(t *testing.T) {
	rm := &resourceManager{}
	ctx := context.Background()

	cases := []struct {
		name    string
		applied svcapitypes.FileSystemSpec
		desired svcapitypes.FileSystemSpec
		path    string
	}{
		{
			// UpdateFileSystemWindowsConfiguration overwrites only non-null
			// members, so an omitted OU is retained rather than cleared.
			name: "self-managed AD organizational unit",
			applied: svcapitypes.FileSystemSpec{
				Type: aws.String("WINDOWS"),
				WindowsConfiguration: &svcapitypes.CreateFileSystemWindowsConfiguration{
					SelfManagedActiveDirectoryConfiguration: &svcapitypes.SelfManagedActiveDirectoryConfiguration{
						DomainName:                          aws.String("corp.example.com"),
						UserName:                            aws.String("svc"),
						OrganizationalUnitDistinguishedName: aws.String("OU=fsx,DC=corp,DC=example,DC=com"),
					},
				},
			},
			desired: svcapitypes.FileSystemSpec{
				Type: aws.String("WINDOWS"),
				WindowsConfiguration: &svcapitypes.CreateFileSystemWindowsConfiguration{
					SelfManagedActiveDirectoryConfiguration: &svcapitypes.SelfManagedActiveDirectoryConfiguration{
						DomainName: aws.String("corp.example.com"),
						UserName:   aws.String("svc"),
					},
				},
			},
			path: "Spec.WindowsConfiguration.SelfManagedActiveDirectoryConfiguration." +
				"OrganizationalUnitDistinguishedName",
		},
		{
			// SizeGiB is required while SizingMode stays USER_PROVISIONED, which
			// no Smithy required flag records.
			name: "lustre read cache size while still USER_PROVISIONED",
			applied: svcapitypes.FileSystemSpec{
				Type: aws.String("LUSTRE"),
				LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{
					DataReadCacheConfiguration: &svcapitypes.LustreReadCacheConfiguration{
						SizingMode: aws.String("USER_PROVISIONED"),
						SizeGiB:    aws.Int64(256),
					},
				},
			},
			desired: svcapitypes.FileSystemSpec{
				Type: aws.String("LUSTRE"),
				LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{
					DataReadCacheConfiguration: &svcapitypes.LustreReadCacheConfiguration{
						SizingMode: aws.String("USER_PROVISIONED"),
					},
				},
			},
			path: "Spec.LustreConfiguration.DataReadCacheConfiguration.SizeGiB",
		},
		{
			name: "openzfs read cache size while still USER_PROVISIONED",
			applied: svcapitypes.FileSystemSpec{
				Type: aws.String("OPENZFS"),
				OpenZFSConfiguration: &svcapitypes.CreateFileSystemOpenZFSConfiguration{
					ReadCacheConfiguration: &svcapitypes.OpenZFSReadCacheConfiguration{
						SizingMode: aws.String("USER_PROVISIONED"),
						SizeGiB:    aws.Int64(128),
					},
				},
			},
			desired: svcapitypes.FileSystemSpec{
				Type: aws.String("OPENZFS"),
				OpenZFSConfiguration: &svcapitypes.CreateFileSystemOpenZFSConfiguration{
					ReadCacheConfiguration: &svcapitypes.OpenZFSReadCacheConfiguration{
						SizingMode: aws.String("USER_PROVISIONED"),
					},
				},
			},
			path: "Spec.OpenZFSConfiguration.ReadCacheConfiguration.SizeGiB",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			latest := newResource(tc.applied)
			desired := newResource(tc.desired)
			desired.ko.Status = *latest.ko.Status.DeepCopy()

			// Guard the premise: a request IS built and, for the AD case, the
			// model reports nothing missing -- so neither earlier check fires and
			// the case genuinely exercises the carried check.
			single := ackcompare.NewDelta()
			single.Add(tc.path, nil, nil)
			input, err := rm.newUpdateRequestPayload(ctx, desired, latest, single)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if input == nil {
				t.Fatal("payload was nil; this case no longer exercises the carried check")
			}
			if carried, known := requestCarriesPath(input, tc.path); !known || carried {
				t.Fatalf("premise broken: got (carried=%v, known=%v)", carried, known)
			}

			if err := rm.rejectUnexpressibleChanges(ctx, desired, latest, single); err == nil {
				t.Fatal("a change the request does not carry must be rejected")
			} else {
				var terminal *ackerr.TerminalError
				if !errors.As(err, &terminal) {
					t.Errorf("error is %T, want *ackerr.TerminalError", err)
				}
				if !strings.Contains(err.Error(), tc.path) {
					t.Errorf("error %q does not name the path", err.Error())
				}
			}

			// And rejected before tags are mutated.
			_, err = rm.customUpdateFileSystem(ctx, desired, latest, deltaAt("Spec.Tags", tc.path))
			if err == nil {
				t.Fatal("expected rejection")
			}
			if strings.Contains(err.Error(), "resource ARN") {
				t.Error("tags were synced before the change was rejected")
			}
		})
	}

	// Changing the OU rather than removing it is carried, so it must pass.
	t.Run("changing the organizational unit is allowed", func(t *testing.T) {
		applied := svcapitypes.FileSystemSpec{
			Type: aws.String("WINDOWS"),
			WindowsConfiguration: &svcapitypes.CreateFileSystemWindowsConfiguration{
				SelfManagedActiveDirectoryConfiguration: &svcapitypes.SelfManagedActiveDirectoryConfiguration{
					OrganizationalUnitDistinguishedName: aws.String("OU=old,DC=corp,DC=example,DC=com"),
				},
			},
		}
		latest := newResource(applied)
		desired := newResource(svcapitypes.FileSystemSpec{
			Type: aws.String("WINDOWS"),
			WindowsConfiguration: &svcapitypes.CreateFileSystemWindowsConfiguration{
				SelfManagedActiveDirectoryConfiguration: &svcapitypes.SelfManagedActiveDirectoryConfiguration{
					OrganizationalUnitDistinguishedName: aws.String("OU=new,DC=corp,DC=example,DC=com"),
				},
			},
		})
		desired.ko.Status = *latest.ko.Status.DeepCopy()
		if err := rm.rejectUnexpressibleChanges(ctx, desired, latest, deltaAt(
			"Spec.WindowsConfiguration.SelfManagedActiveDirectoryConfiguration."+
				"OrganizationalUnitDistinguishedName",
		)); err != nil {
			t.Errorf("unexpected rejection: %v", err)
		}
	})
}

// TestRejectNestedLeafRemovals: DifferentAt matches ancestors, so probing a
// nested leaf activates the branch for its enclosing struct and the payload
// comes back non-nil even though the removed leaf is not carried. Each leaf
// below is REQUIRED in its SDK shape, so FSx would reject the request -- after
// tags had already been mutated.
func TestRejectNestedLeafRemovals(t *testing.T) {
	rm := &resourceManager{}
	ctx := context.Background()

	cases := []struct {
		name    string
		applied svcapitypes.FileSystemSpec
		desired svcapitypes.FileSystemSpec
		path    string
	}{
		{
			name: "windows audit log level",
			applied: svcapitypes.FileSystemSpec{
				Type: aws.String("WINDOWS"),
				WindowsConfiguration: &svcapitypes.CreateFileSystemWindowsConfiguration{
					AuditLogConfiguration: &svcapitypes.WindowsAuditLogCreateConfiguration{
						FileAccessAuditLogLevel:      aws.String("SUCCESS_ONLY"),
						FileShareAccessAuditLogLevel: aws.String("SUCCESS_ONLY"),
					},
				},
			},
			desired: svcapitypes.FileSystemSpec{
				Type: aws.String("WINDOWS"),
				WindowsConfiguration: &svcapitypes.CreateFileSystemWindowsConfiguration{
					AuditLogConfiguration: &svcapitypes.WindowsAuditLogCreateConfiguration{
						FileShareAccessAuditLogLevel: aws.String("SUCCESS_ONLY"),
					},
				},
			},
			path: "Spec.WindowsConfiguration.AuditLogConfiguration.FileAccessAuditLogLevel",
		},
		{
			name: "lustre log configuration level",
			applied: svcapitypes.FileSystemSpec{
				Type: aws.String("LUSTRE"),
				LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{
					LogConfiguration: &svcapitypes.LustreLogCreateConfiguration{
						Level:       aws.String("WARN_ERROR"),
						Destination: aws.String("arn:aws:logs:us-west-2:1234:log-group:/aws/fsx/x"),
					},
				},
			},
			desired: svcapitypes.FileSystemSpec{
				Type: aws.String("LUSTRE"),
				LustreConfiguration: &svcapitypes.CreateFileSystemLustreConfiguration{
					LogConfiguration: &svcapitypes.LustreLogCreateConfiguration{
						Destination: aws.String("arn:aws:logs:us-west-2:1234:log-group:/aws/fsx/x"),
					},
				},
			},
			path: "Spec.LustreConfiguration.LogConfiguration.Level",
		},
		{
			name: "windows fsrm service enabled",
			applied: svcapitypes.FileSystemSpec{
				Type: aws.String("WINDOWS"),
				WindowsConfiguration: &svcapitypes.CreateFileSystemWindowsConfiguration{
					FsrmConfiguration: &svcapitypes.WindowsFsrmConfiguration{
						FsrmServiceEnabled:  aws.Bool(true),
						EventLogDestination: aws.String("arn:aws:logs:us-west-2:1234:log-group:/aws/fsx/y"),
					},
				},
			},
			desired: svcapitypes.FileSystemSpec{
				Type: aws.String("WINDOWS"),
				WindowsConfiguration: &svcapitypes.CreateFileSystemWindowsConfiguration{
					FsrmConfiguration: &svcapitypes.WindowsFsrmConfiguration{
						EventLogDestination: aws.String("arn:aws:logs:us-west-2:1234:log-group:/aws/fsx/y"),
					},
				},
			},
			path: "Spec.WindowsConfiguration.FsrmConfiguration.FsrmServiceEnabled",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			latest := newResource(tc.applied)
			desired := newResource(tc.desired)
			desired.ko.Status = *latest.ko.Status.DeepCopy()

			// The payload-nil probe alone cannot see this: the enclosing struct
			// still has members, so a request is built.
			single := ackcompare.NewDelta()
			single.Add(tc.path, nil, nil)
			input, err := rm.newUpdateRequestPayload(ctx, desired, latest, single)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if input == nil {
				t.Skip("payload was nil; this case no longer exercises the ancestor-match gap")
			}

			if err := rm.rejectUnexpressibleChanges(ctx, desired, latest, single); err == nil {
				t.Fatal("a removed nested leaf must be rejected")
			} else {
				var terminal *ackerr.TerminalError
				if !errors.As(err, &terminal) {
					t.Errorf("error is %T, want *ackerr.TerminalError", err)
				}
				if !strings.Contains(err.Error(), tc.path) {
					t.Errorf("error %q does not name the leaf", err.Error())
				}
			}

			// And it must be rejected before tags are synced.
			_, err = rm.customUpdateFileSystem(
				ctx, desired, latest, deltaAt("Spec.Tags", tc.path),
			)
			if err == nil {
				t.Fatal("expected rejection")
			}
			if strings.Contains(err.Error(), "resource ARN") {
				t.Error("tags were synced before the removal was rejected")
			}
		})
	}

	t.Run("a nested leaf that is still set is not rejected", func(t *testing.T) {
		spec := svcapitypes.FileSystemSpec{
			Type: aws.String("WINDOWS"),
			WindowsConfiguration: &svcapitypes.CreateFileSystemWindowsConfiguration{
				AuditLogConfiguration: &svcapitypes.WindowsAuditLogCreateConfiguration{
					FileAccessAuditLogLevel:      aws.String("FAILURE_ONLY"),
					FileShareAccessAuditLogLevel: aws.String("SUCCESS_ONLY"),
				},
			},
		}
		latest := newResource(spec)
		desired := newResource(spec)
		desired.ko.Status = *latest.ko.Status.DeepCopy()
		if err := rm.rejectUnexpressibleChanges(ctx, desired, latest,
			deltaAt("Spec.WindowsConfiguration.AuditLogConfiguration.FileAccessAuditLogLevel"),
		); err != nil {
			t.Errorf("unexpected rejection: %v", err)
		}
	})
}

func TestDeltaPathsOutsideTags(t *testing.T) {
	if got := deltaPathsOutsideTags(nil); got != nil {
		t.Errorf("nil delta: got %v", got)
	}
	if got := deltaPathsOutsideTags(ackcompare.NewDelta()); got != nil {
		t.Errorf("empty delta: got %v", got)
	}
	if got := deltaPathsOutsideTags(deltaAt("Spec.Tags")); got != nil {
		t.Errorf("tags-only delta must report nothing, got %v", got)
	}
	got := deltaPathsOutsideTags(deltaAt(
		"Spec.Tags", "Spec.StorageCapacity", "Spec.LustreConfiguration.ImportPath",
	))
	want := []string{"Spec.LustreConfiguration.ImportPath", "Spec.StorageCapacity"}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v (sorted, tags excluded)", got, want)
		}
	}
}

// TestRejectEmptyResolvedPasswords: SecretValueFromReference returns ("", nil)
// for an empty key, and the generated builder then omits the password. Creation
// could succeed without it while the reference is recorded as applied, after
// which filling that Secret is never detected.
func TestRejectEmptyResolvedPasswords(t *testing.T) {
	declared := newResource(svcapitypes.FileSystemSpec{
		Type: aws.String("ONTAP"),
		OntapConfiguration: &svcapitypes.CreateFileSystemOntapConfiguration{
			FsxAdminPassword: newSecretRef("default", "creds", "password"),
		},
	})

	t.Run("omitted password is rejected", func(t *testing.T) {
		// What the generated builder produces when the Secret is empty.
		input := &svcsdk.CreateFileSystemInput{
			OntapConfiguration: &svcsdktypes.CreateFileSystemOntapConfiguration{},
		}
		err := rejectEmptyResolvedPasswords(declared, input)
		if err == nil {
			t.Fatal("an omitted password must be rejected")
		}
		// Recoverable, not terminal: the Secret is usually filled moments later.
		var terminal *ackerr.TerminalError
		if errors.As(err, &terminal) {
			t.Error("an empty Secret should be recoverable, not terminal")
		}
		if !strings.Contains(err.Error(), "empty value") {
			t.Errorf("error %q should explain the empty value", err.Error())
		}
	})

	t.Run("present password passes", func(t *testing.T) {
		input := &svcsdk.CreateFileSystemInput{
			OntapConfiguration: &svcsdktypes.CreateFileSystemOntapConfiguration{
				FsxAdminPassword: aws.String("secret"),
			},
		}
		if err := rejectEmptyResolvedPasswords(declared, input); err != nil {
			t.Errorf("unexpected error: %v", err)
		}
	})

	t.Run("undeclared password is not required", func(t *testing.T) {
		none := newResource(svcapitypes.FileSystemSpec{Type: aws.String("LUSTRE")})
		if err := rejectEmptyResolvedPasswords(none, &svcsdk.CreateFileSystemInput{}); err != nil {
			t.Errorf("unexpected error: %v", err)
		}
		if err := rejectEmptyResolvedPasswords(nil, nil); err != nil {
			t.Errorf("unexpected error: %v", err)
		}
	})

	t.Run("self-managed AD password is checked too", func(t *testing.T) {
		win := newResource(svcapitypes.FileSystemSpec{
			Type: aws.String("WINDOWS"),
			WindowsConfiguration: &svcapitypes.CreateFileSystemWindowsConfiguration{
				SelfManagedActiveDirectoryConfiguration: &svcapitypes.SelfManagedActiveDirectoryConfiguration{
					Password: newSecretRef("default", "ad-creds", "password"),
				},
			},
		})
		input := &svcsdk.CreateFileSystemInput{
			WindowsConfiguration: &svcsdktypes.CreateFileSystemWindowsConfiguration{
				SelfManagedActiveDirectoryConfiguration: &svcsdktypes.SelfManagedActiveDirectoryConfiguration{},
			},
		}
		if err := rejectEmptyResolvedPasswords(win, input); err == nil {
			t.Error("an omitted AD password must be rejected")
		}
	})
}

// TestTerminalIfFailed: FSx documents FAILED as unrecoverable. Without this the
// resource is requeued forever, since synced.when lists only AVAILABLE.
func TestTerminalIfFailed(t *testing.T) {
	mk := func(lifecycle string, msg *string) *svcapitypes.FileSystem {
		ko := &svcapitypes.FileSystem{
			Status: svcapitypes.FileSystemStatus{Lifecycle: aws.String(lifecycle)},
		}
		if msg != nil {
			ko.Status.FailureDetails = &svcapitypes.FileSystemFailureDetails{Message: msg}
		}
		return ko
	}

	for _, lifecycle := range []string{"AVAILABLE", "CREATING", "UPDATING", "DELETING", "MISCONFIGURED"} {
		if err := terminalIfFailed(mk(lifecycle, nil)); err != nil {
			t.Errorf("%s must not be terminal: %v", lifecycle, err)
		}
	}
	if err := terminalIfFailed(nil); err != nil {
		t.Errorf("nil resource: %v", err)
	}
	if err := terminalIfFailed(&svcapitypes.FileSystem{}); err != nil {
		t.Errorf("nil lifecycle: %v", err)
	}

	err := terminalIfFailed(mk("FAILED", aws.String("subnet has no free addresses")))
	if err == nil {
		t.Fatal("FAILED must be terminal")
	}
	var terminal *ackerr.TerminalError
	if !errors.As(err, &terminal) {
		t.Errorf("error is %T, want *ackerr.TerminalError", err)
	}
	// The reason has to reach the condition message, or the user learns nothing.
	if !strings.Contains(err.Error(), "subnet has no free addresses") {
		t.Errorf("error %q does not carry FailureDetails", err.Error())
	}

	// Absent FailureDetails must still produce a usable message.
	bare := terminalIfFailed(mk("FAILED", nil))
	if bare == nil || !strings.Contains(bare.Error(), "FAILED") {
		t.Errorf("bare FAILED error = %v", bare)
	}

	// A CR being deleted must NOT go terminal on read: the delete path calls
	// ReadOne first and aborts on any error but NotFound, so the finalizer would
	// never be released -- and deleting is the documented recovery for FAILED.
	deleting := mk("FAILED", aws.String("boom"))
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	if err := terminalIfFailed(deleting); err != nil {
		t.Errorf("a FAILED file system being deleted must not go terminal: %v", err)
	}
}

// TestSetDeleteFileSystemConfigurationONTAP pins the fact that ONTAP is a
// deliberate no-op: the FSx API has no DeleteFileSystemOntapConfiguration
// shape, so there is nowhere to put SkipFinalBackup.
func TestSetDeleteFileSystemConfigurationONTAP(t *testing.T) {
	r := newAnnotatedResource(aws.String("ONTAP"), skipFinalBackupAnnotation("false"))
	input := &svcsdk.DeleteFileSystemInput{}

	if err := setDeleteFileSystemConfiguration(r, input); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if input.LustreConfiguration != nil ||
		input.WindowsConfiguration != nil ||
		input.OpenZFSConfiguration != nil {
		t.Error("no per-type config should be set for ONTAP")
	}
}

// TestSetDeleteFileSystemConfigurationNilType covers a FileSystem whose Spec
// never got a type, e.g. a delete arriving before the create ever succeeded.
// Dereferencing FileSystemType there would panic on the finalizer path.
func TestSetDeleteFileSystemConfigurationNilType(t *testing.T) {
	r := newAnnotatedResource(nil, skipFinalBackupAnnotation("false"))
	input := &svcsdk.DeleteFileSystemInput{}

	if err := setDeleteFileSystemConfiguration(r, input); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if input.LustreConfiguration != nil ||
		input.WindowsConfiguration != nil ||
		input.OpenZFSConfiguration != nil {
		t.Error("no per-type config should be set when FileSystemType is nil")
	}
}

// TestSetDeleteFileSystemConfigurationBadAnnotation asserts a malformed
// annotation is a retryable, non-terminal error. An annotation edit does not
// bump the generation, so a Terminal error would leave the delete stuck until
// the next resync; silently defaulting would destroy a final backup the user
// explicitly asked for.
func TestSetDeleteFileSystemConfigurationBadAnnotation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		typ        string
		annotation string
		value      string
	}{
		{"skip final backup", "WINDOWS", svcapitypes.SkipFinalBackupAnnotation, "nope"},
		{"OpenZFS options", "OPENZFS", svcapitypes.OpenZFSDeleteOptionsAnnotation, "NOT_AN_OPTION"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newAnnotatedResource(aws.String(tc.typ), map[string]string{tc.annotation: tc.value})
			input := &svcsdk.DeleteFileSystemInput{}

			err := setDeleteFileSystemConfiguration(r, input)
			if err == nil {
				t.Fatal("expected an error for an unparseable annotation value")
			}
			var terminal *ackerr.TerminalError
			if errors.As(err, &terminal) {
				t.Errorf("error is %T, want a retryable (non-terminal) error", err)
			}
			// The message has to name the annotation, since it is the only
			// thing the user can act on from the resource's condition.
			if !strings.Contains(err.Error(), tc.annotation) {
				t.Errorf("error %q does not name the offending annotation", err.Error())
			}
			if input.WindowsConfiguration != nil || input.OpenZFSConfiguration != nil {
				t.Error("no config should be built when the annotation is invalid")
			}
		})
	}
}

func TestIsDeleting(t *testing.T) {
	tests := []struct {
		name      string
		lifecycle *string
		want      bool
	}{
		{"nil lifecycle", nil, false},
		{"available", aws.String("AVAILABLE"), false},
		{"creating", aws.String("CREATING"), false},
		{"deleting", aws.String("DELETING"), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newResource(svcapitypes.FileSystemSpec{})
			r.ko.Status.Lifecycle = tt.lifecycle
			if got := isDeleting(r); got != tt.want {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
		})
	}
	if isDeleting(nil) {
		t.Fatal("isDeleting(nil) must be false")
	}
}

func TestRecoverObservedWindowsAliases(t *testing.T) {
	const fsID = "fs-0123456789abcdef0"
	resp := func(names ...string) *svcsdk.DescribeFileSystemsOutput {
		var aliases []svcsdktypes.Alias
		for _, n := range names {
			aliases = append(aliases, svcsdktypes.Alias{Name: aws.String(n)})
		}
		return &svcsdk.DescribeFileSystemsOutput{FileSystems: []svcsdktypes.FileSystem{{
			FileSystemId:         aws.String(fsID),
			WindowsConfiguration: &svcsdktypes.WindowsFileSystemConfiguration{Aliases: aliases},
		}}}
	}
	desiredWith := func(names ...string) *resource {
		r := newResource(svcapitypes.FileSystemSpec{
			Type:                 aws.String("WINDOWS"),
			WindowsConfiguration: &svcapitypes.CreateFileSystemWindowsConfiguration{},
		})
		for _, n := range names {
			r.ko.Spec.WindowsConfiguration.Aliases = append(
				r.ko.Spec.WindowsConfiguration.Aliases, aws.String(n))
		}
		return r
	}
	// What sdkFind builds: the desired object with the output member dropped.
	latestFrom := func(desired *resource) *svcapitypes.FileSystem {
		ko := desired.ko.DeepCopy()
		ko.Status.ID = aws.String(fsID)
		ko.Spec.WindowsConfiguration.Aliases = desired.ko.Spec.WindowsConfiguration.Aliases
		return ko
	}

	tests := []struct {
		name     string
		desired  []string
		observed []string
		want     []string
		wantDiff bool
	}{
		{
			name:     "matching aliases keep the declared form",
			desired:  []string{"FS.Example.com", "b.example.com"},
			observed: []string{"b.example.com", "fs.example.com"},
			want:     []string{"FS.Example.com", "b.example.com"},
		},
		{
			name:     "an alias added in the Spec is visible",
			desired:  []string{"a.example.com", "b.example.com"},
			observed: []string{"a.example.com"},
			want:     []string{"a.example.com"},
			wantDiff: true,
		},
		{
			name:     "an alias removed from the Spec is visible",
			desired:  nil,
			observed: []string{"a.example.com"},
			want:     []string{"a.example.com"},
			wantDiff: true,
		},
		{
			name: "none declared, none observed",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			desired := desiredWith(tt.desired...)
			ko := latestFrom(desired)
			recoverObservedWindowsAliases(desired, resp(tt.observed...), ko)

			got := aws.ToStringSlice(ko.Spec.WindowsConfiguration.Aliases)
			if len(got) != len(tt.want) {
				t.Fatalf("Aliases = %v, want %v", got, tt.want)
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Fatalf("Aliases = %v, want %v", got, tt.want)
				}
			}
			delta := newResourceDelta(desired, &resource{ko: ko})
			if d := delta.DifferentAt("Spec.WindowsConfiguration.Aliases"); d != tt.wantDiff {
				t.Errorf("DifferentAt(Aliases) = %v, want %v", d, tt.wantDiff)
			}
		})
	}

	t.Run("nil safety", func(t *testing.T) {
		recoverObservedWindowsAliases(nil, nil, nil)
		ko := latestFrom(desiredWith("a.example.com"))
		recoverObservedWindowsAliases(desiredWith(), &svcsdk.DescribeFileSystemsOutput{}, ko)
		if len(ko.Spec.WindowsConfiguration.Aliases) != 1 {
			t.Error("an absent Describe entry must leave Aliases untouched")
		}
	})
}

// An alias edit cannot be expressed by UpdateFileSystem, so once the delta sees
// it the preflight must reject it before any side effect.
func TestAliasEditRejectedByPreflight(t *testing.T) {
	rm := &resourceManager{}
	desired := newResource(svcapitypes.FileSystemSpec{
		Type: aws.String("WINDOWS"),
		WindowsConfiguration: &svcapitypes.CreateFileSystemWindowsConfiguration{
			Aliases: aws.StringSlice([]string{"a.example.com", "b.example.com"}),
		},
	})
	latest := newResource(svcapitypes.FileSystemSpec{
		Type: aws.String("WINDOWS"),
		WindowsConfiguration: &svcapitypes.CreateFileSystemWindowsConfiguration{
			Aliases: aws.StringSlice([]string{"a.example.com"}),
		},
	})
	_, err := rm.customUpdateFileSystem(
		context.Background(), desired, latest, newResourceDelta(desired, latest),
	)
	var terminal *ackerr.TerminalError
	if !errors.As(err, &terminal) {
		t.Fatalf("error is %T, want *ackerr.TerminalError: %v", err, err)
	}
}
