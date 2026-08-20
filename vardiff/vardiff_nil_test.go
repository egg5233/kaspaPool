package vardiff

import (
	"testing"

	"github.com/egg5233/kaspool/config"
)

func TestNewVarDiffNilOptions(t *testing.T) {
	if vd := NewVarDiff(nil); vd != nil {
		t.Fatal("NewVarDiff(nil) should return nil (fixed difficulty)")
	}
}

func TestNewVarDiffRejectsZeroTimings(t *testing.T) {
	cases := []config.VarDiffOptions{
		{TargetTime: 0, RetargetTime: 90},
		{TargetTime: 15, RetargetTime: 0},
		{TargetTime: -1, RetargetTime: 90},
	}
	for _, opts := range cases {
		if vd := NewVarDiff(&opts); vd != nil {
			t.Errorf("NewVarDiff(%+v) should return nil", opts)
		}
	}
}

func TestNewVarDiffValidOptions(t *testing.T) {
	vd := NewVarDiff(&config.VarDiffOptions{
		MinDiff:       8,
		MaxDiff:       512,
		TargetTime:    15,
		RetargetTime:  90,
		MaxTargetTime: 18,
		MinTargetTime: 12,
	})
	if vd == nil {
		t.Fatal("NewVarDiff with valid options returned nil")
	}
}
