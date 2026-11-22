package domain

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"
)

func TestTargetResultUnmarshalEmptyUUIDs(t *testing.T) {
	raw := []byte(`{"target_id":"","campaign_id":"","tenant_id":"00000000-0000-0000-0000-000000000001","phone_number":"9159570933","status":"sent","timestamp":"2026-08-28T11:40:48.138388Z","chat_id":"80356474","messenger_type":"MAX"}`)
	var result TargetResult
	if err := json.Unmarshal(raw, &result); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if result.TargetID != uuid.Nil {
		t.Fatalf("target_id want nil, got %s", result.TargetID)
	}
	if result.CampaignID != uuid.Nil {
		t.Fatalf("campaign_id want nil, got %s", result.CampaignID)
	}
	if result.TenantID == uuid.Nil {
		t.Fatalf("tenant_id should parse")
	}
	if result.ChatID != "80356474" {
		t.Fatalf("chat_id: %q", result.ChatID)
	}
}

func TestTargetResultUnmarshalOmittedUUIDs(t *testing.T) {
	raw := []byte(`{"status":"viewed","chat_id":"473868399","timestamp":"2026-08-28T10:58:40.590867Z"}`)
	var result TargetResult
	if err := json.Unmarshal(raw, &result); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if result.Status != TaskStatusViewed {
		t.Fatalf("status: %s", result.Status)
	}
	if result.ChatID != "473868399" {
		t.Fatalf("chat_id: %q", result.ChatID)
	}
}

func TestTargetResultUnmarshalWithAccountAndErrorCode(t *testing.T) {
	raw := []byte(`{"target_id":"01a045ee-9788-7674-8f8b-bd8a25f50e9c","campaign_id":"01a045ee-9785-78ae-9de8-ff8e344d8f85","tenant_id":"00000000-0000-0000-0000-000000000001","tenant_account_id":"00000000-0000-0000-0000-00000000000a","account_id":"A","phone_number":"9601689438","status":"failed","error_code":"SESSION_EXPIRED","error_message":"session gone","timestamp":"2026-08-28T01:15:59.006895Z"}`)
	var result TargetResult
	if err := json.Unmarshal(raw, &result); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if result.AccountID != "A" {
		t.Fatalf("account_id: %q", result.AccountID)
	}
	if result.ErrorCode != ErrorCodeSessionExpired {
		t.Fatalf("error_code: %q", result.ErrorCode)
	}
	if result.TenantAccountID == uuid.Nil {
		t.Fatal("tenant_account_id should parse")
	}
}
