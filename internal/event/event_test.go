package event

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

const validID = "01890123-4567-7890-a123-456789abcdef"

func TestDecodeWithSuccess(t *testing.T) {
	testjson := `{"timestamp": 1790085318, "key": "input_traffic", "value": 100.5}`

	wantTs := uint64(1790085318)
	wantKey := "input_traffic"
	wantVal := 100.5

	metric := Event{}
	if err := json.Unmarshal([]byte(testjson), &metric); err != nil {
		t.Fatalf("error decoding json; err: %v", err)
	}

	if metric.Timestamp == nil {
		t.Fatal("missing timestamp in received json")
	}

	if *metric.Timestamp != wantTs {
		t.Fatalf("invalid value for timestamp: %v, want : %v", metric.Timestamp, wantTs)
	}

	if metric.Key != wantKey {
		t.Fatalf("invalid value for Key: %v, want : %v", metric.Key, wantKey)
	}

	if metric.Value == nil {
		t.Fatalf("invalid value nil for Value, want : %v", wantVal)
	}

	if *metric.Value != wantVal {
		t.Fatalf("invalid value for Value: %v, want : %v", metric.Value, wantVal)
	}
}

func TestDecodeWithFail(t *testing.T) {
	testjson := `{"timestamp": 1790085318, "key": "input_traffic", "value": "100.5"}`

	metric := Event{}
	if err := json.Unmarshal([]byte(testjson), &metric); err == nil {
		t.Fatal("expected an error for value encoded as string")
	}
}

func TestDecodeWithoutValue(t *testing.T) {
	testjson := `{"timestamp": 1790085318, "key": "input_traffic"}`

	metric := Event{}
	if err := json.Unmarshal([]byte(testjson), &metric); err != nil {
		t.Fatalf("error decoding json; err: %v", err)
	}

	if metric.Value != nil {
		t.Fatalf("invalid value for Value: %v, want : nil", metric.Value)
	}
}

func TestDecodeWithValueZero(t *testing.T) {
	testjson := `{"timestamp": 1790085318, "key": "input_traffic", "value": 0}`

	wantVal := 0.0

	metric := Event{}
	if err := json.Unmarshal([]byte(testjson), &metric); err != nil {
		t.Fatalf("error decoding json; err: %v", err)
	}

	if metric.Value == nil {
		t.Fatalf("invalid value nil for Value, want : %v", wantVal)
	}

	if *metric.Value != wantVal {
		t.Fatalf("invalid value for Value: %v, want : %v", metric.Value, wantVal)
	}
}

func TestValidateEvent(t *testing.T) {
	type testCase struct {
		name    string
		event   Event
		wantErr bool
	}

	now := time.Date(2026, 10, 13, 0, 0, 0, 0, time.UTC)
	validTs := uint64(now.Unix())

	tests := []testCase{
		{
			name:    "valid id",
			event:   Event{ID: validID, Timestamp: new(validTs), Key: "input_traffic", Value: new(100.0)},
			wantErr: false,
		},
		{
			name:    "255 x ç in key",
			event:   Event{ID: validID, Timestamp: new(validTs), Key: strings.Repeat("ç", 255), Value: new(100.0)},
			wantErr: false,
		},
		{
			name:    "missing id",
			event:   Event{Timestamp: new(validTs), Key: "input_traffic", Value: new(100.0)},
			wantErr: true,
		},
		{
			name:    "id = abc",
			event:   Event{ID: "abc", Timestamp: new(validTs), Key: "input_traffic", Value: new(100.0)},
			wantErr: true,
		},
		{
			name:    "id v4",
			event:   Event{ID: "380b7a52-7f5b-44ee-a71a-e33727055168", Timestamp: new(validTs), Key: "input_traffic", Value: new(100.0)},
			wantErr: true,
		},
		{
			name:    "id with brackets",
			event:   Event{ID: "{01890123-4567-7890-a123-456789abcdef}", Timestamp: new(validTs), Key: "input_traffic", Value: new(100.0)},
			wantErr: true,
		},
		{
			name:    "id without hifens",
			event:   Event{ID: "0189012345677890a123456789abcdef", Timestamp: new(validTs), Key: "input_traffic", Value: new(100.0)},
			wantErr: true,
		},
		{
			name:    "256 x a in key",
			event:   Event{ID: validID, Timestamp: new(validTs), Key: strings.Repeat("a", 256), Value: new(100.0)},
			wantErr: true,
		},
		{
			name:    `a\x00b in key`,
			event:   Event{ID: validID, Timestamp: new(validTs), Key: "a\x00b", Value: new(100.0)},
			wantErr: true,
		},
		{
			name:    "missing timestamp",
			event:   Event{ID: validID, Key: "input_traffic", Value: new(100.0)},
			wantErr: true,
		},
		{
			name:    "empty key",
			event:   Event{ID: validID, Timestamp: new(validTs), Key: "", Value: new(100.0)},
			wantErr: true,
		},
		{
			name:    "missing value",
			event:   Event{ID: validID, Timestamp: new(validTs), Key: "input_traffic"},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {

			err := tc.event.Validate()

			if (err == nil) == tc.wantErr {
				t.Errorf("Validate() err = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}

}
