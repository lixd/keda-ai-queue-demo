package task

import "testing"

func TestStatusValidate(t *testing.T) {
	statuses := []Status{StatusQueued, StatusProcessing, StatusCompleted, StatusFailed}
	for _, status := range statuses {
		if err := status.Validate(); err != nil {
			t.Fatalf("expected status %q to be valid: %v", status, err)
		}
	}
}

func TestStatusValidateRejectsUnknown(t *testing.T) {
	if err := Status("unknown").Validate(); err == nil {
		t.Fatal("expected invalid status error")
	}
}
