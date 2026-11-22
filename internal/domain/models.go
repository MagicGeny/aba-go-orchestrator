package domain

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/google/uuid"
)

type TenantType string

const (
	TenantTypeBeauty      TenantType = "beauty"
	TenantTypeAutoService TenantType = "auto_service"
	TenantTypeFitness     TenantType = "fitness"
	TenantTypeMedical     TenantType = "medical"
	TenantTypeRetail      TenantType = "retail"
	TenantTypeGeneric     TenantType = "generic"
)

type CampaignStatus string

const (
	CampaignStatusDraft      CampaignStatus = "draft"
	CampaignStatusProcessing CampaignStatus = "processing"
	CampaignStatusCompleted  CampaignStatus = "completed"
	CampaignStatusPaused     CampaignStatus = "paused"
	CampaignStatusFailed     CampaignStatus = "failed"
	CampaignStatusStopped    CampaignStatus = "stopped"
)

type TaskStatus string

const (
	TaskStatusPending             TaskStatus = "pending"
	TaskStatusSent                TaskStatus = "sent"
	TaskStatusDelivered           TaskStatus = "delivered"
	TaskStatusViewed              TaskStatus = "viewed"
	TaskStatusFailed              TaskStatus = "failed"
	TaskStatusReplied             TaskStatus = "replied"
	TaskStatusUserNotFoundByPhone TaskStatus = "user_not_found_by_phone"
	TaskStatusRetryPending        TaskStatus = "retry_pending"
	TaskStatusDeliveryUnknown     TaskStatus = "delivery_unknown"
)

const (
	DefaultMessengerType        = "MAX"
	OutboxEventSend             = "message.send"
	OutboxEventSendExistingChat = "message.send_existing_chat"
)

// StatusText returns Russian text for status
func (s TaskStatus) StatusText() string {
	switch s {
	case TaskStatusPending:
		return "Ожидает отправки"
	case TaskStatusSent:
		return "Отправлено"
	case TaskStatusDelivered:
		return "Доставлено"
	case TaskStatusViewed:
		return "Просмотрено"
	case TaskStatusFailed:
		return "Ошибка"
	case TaskStatusReplied:
		return "Ответ получен"
	case TaskStatusUserNotFoundByPhone:
		return "Пользователь не найден"
	case TaskStatusRetryPending:
		return "Ожидает повторной отправки"
	case TaskStatusDeliveryUnknown:
		return "Статус доставки неизвестен"
	default:
		return "Неизвестно"
	}
}

func (s TaskStatus) IsErrorStatus() bool {
	return s == TaskStatusFailed || s == TaskStatusUserNotFoundByPhone || s == TaskStatusDeliveryUnknown
}

// Rank is used so viewed/replied cannot be overwritten by an earlier status.
func (s TaskStatus) Rank() int {
	switch s {
	case TaskStatusReplied:
		return 4
	case TaskStatusViewed:
		return 3
	case TaskStatusSent, TaskStatusDelivered:
		return 2
	case TaskStatusPending, TaskStatusRetryPending:
		return 1
	default:
		return 0
	}
}

type Tenant struct {
	ID              uuid.UUID  `json:"id"`
	Name            string     `json:"name"`
	Type            TenantType `json:"type"`
	AdminPhone      string     `json:"admin_phone"`
	AdminMessenger  string     `json:"admin_messenger"`
	KeycloakGroupID *string    `json:"keycloak_group_id,omitempty"`
	CreatedAt       time.Time  `json:"created_at"`
	UpdatedAt       time.Time  `json:"updated_at"`
}

type Campaign struct {
	ID                      uuid.UUID      `json:"id"`
	TenantID                uuid.UUID      `json:"tenant_id"`
	Name                    string         `json:"name"`
	MessageTemplate         string         `json:"message_template"`
	Status                  CampaignStatus `json:"status"`
	OriginalExcelName       string         `json:"original_excel_name"`
	OriginalExcelPath       *string        `json:"-"` // Don't serialize to JSON
	ProcessedExcelPath      *string        `json:"-"` // Don't serialize to JSON
	AttachmentURL           *string        `json:"attachment_url,omitempty"`
	AttachmentName          *string        `json:"attachment_name,omitempty"`
	Deleted                 bool           `json:"deleted"`
	StartImmediately        bool           `json:"start_immediately"`
	TimeToStart             *time.Time     `json:"time_to_start"`
	ProcessedCount          int            `json:"processed_count"`
	TotalCount              int            `json:"total_count"`
	ErrorCount              int            `json:"error_count"`
	EstimatedDays           *int           `json:"estimated_days,omitempty"`
	ScheduledCompletionDate *time.Time     `json:"scheduled_completion_date,omitempty"`
	FallbackToVKAllowed     bool           `json:"fallback_to_vk_allowed"`
	CreatedAt               time.Time      `json:"created_at"`
	UpdatedAt               time.Time      `json:"updated_at"`
}

type CampaignTarget struct {
	ID              uuid.UUID  `json:"id"`
	CampaignID      uuid.UUID  `json:"campaign_id"`
	TenantID        uuid.UUID  `json:"tenant_id,omitempty"`
	TenantAccountID *uuid.UUID `json:"tenant_account_id,omitempty"`
	// SenderAccountPhone is the human-readable phone of the sender account
	// (tenant_accounts.phone_number) resolved via TenantAccountID. It is filled
	// only by report queries (GetCampaignTargets) and stays nil when the account
	// or its phone is unavailable.
	SenderAccountPhone *string    `json:"sender_account_phone,omitempty"`
	ClientName         string     `json:"client_name"`
	PhoneNormalized    string     `json:"phone_normalized"`
	MessengerType      string     `json:"messenger_type"`
	ExcelRowIndex      int        `json:"excel_row_index"`
	Status             TaskStatus `json:"status"`
	LastError          *string    `json:"last_error,omitempty"`
	LastErrorCode      *string    `json:"last_error_code,omitempty"`
	LastErrorMessage   *string    `json:"last_error_message,omitempty"`
	AttemptCount       int        `json:"attempt_count"`
	NextAttemptAt      *time.Time `json:"next_attempt_at,omitempty"`
	SentAt             *time.Time `json:"sent_at,omitempty"`
	RepliedAt          *time.Time `json:"replied_at,omitempty"`
	LastReplyText      *string    `json:"last_reply_text,omitempty"`
	CreatedAt          time.Time  `json:"created_at"`
	UpdatedAt          time.Time  `json:"updated_at"`
}

type OutboxMessage struct {
	ID              uuid.UUID  `json:"id"`
	EventType       string     `json:"event_type"`
	Payload         []byte     `json:"payload"`
	Status          string     `json:"status"`
	TenantID        uuid.UUID  `json:"tenant_id,omitempty"`
	TenantAccountID uuid.UUID  `json:"tenant_account_id,omitempty"`
	AccountKey      string     `json:"account_key,omitempty"`
	CreatedAt       time.Time  `json:"created_at"`
	ProcessedAt     *time.Time `json:"processed_at,omitempty"`
}

type CampaignReply struct {
	ID               uuid.UUID  `json:"id"`
	CampaignTargetID uuid.UUID  `json:"campaign_target_id"`
	TenantID         uuid.UUID  `json:"tenant_id,omitempty"`
	TenantAccountID  *uuid.UUID `json:"tenant_account_id,omitempty"`
	MessageText      string     `json:"message_text"`
	ReceivedAt       time.Time  `json:"received_at"`
	CreatedAt        time.Time  `json:"created_at"`
	UpdatedAt        time.Time  `json:"updated_at"`
}

type TenantAccount struct {
	ID            uuid.UUID  `json:"id"`
	TenantID      uuid.UUID  `json:"tenant_id"`
	AccountKey    string     `json:"account_key"`
	PhoneNumber   string     `json:"phone_number"`
	ProxyURL      string     `json:"proxy_url"`
	Status        string     `json:"status"`
	DailyLimit    int        `json:"daily_limit"`
	CooldownUntil *time.Time `json:"cooldown_until,omitempty"`
	UsedToday     int        `json:"used_today,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
	UpdatedAt     time.Time  `json:"updated_at"`
}

func (a *TenantAccount) RemainingToday() int {
	if a == nil {
		return 0
	}
	left := a.DailyLimit - a.UsedToday
	if left < 0 {
		return 0
	}
	return left
}

func (a *TenantAccount) IsAssignable(now time.Time) bool {
	if a == nil {
		return false
	}
	if a.Status == AccountStatusDisabled {
		return false
	}
	if a.Status == AccountStatusCooldown && a.CooldownUntil != nil && a.CooldownUntil.After(now) {
		return false
	}
	return a.RemainingToday() > 0
}

type BlockedRecipient struct {
	TenantID        uuid.UUID `json:"tenant_id"`
	PhoneNormalized string    `json:"phone_normalized"`
	BlockedAt       time.Time `json:"blocked_at"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}

type ChatPhoneMapping struct {
	ID               uuid.UUID `json:"id"`
	ChatID           string    `json:"chat_id"`
	CampaignID       uuid.UUID `json:"campaign_id"`
	CampaignTargetID uuid.UUID `json:"campaign_target_id"`
	PhoneNormalized  string    `json:"phone_normalized"`
	TenantID         uuid.UUID `json:"tenant_id"`
	TenantAccountID  uuid.UUID `json:"tenant_account_id,omitempty"`
	MessengerType    string    `json:"messenger_type"`
	ViewerID         *int64    `json:"viewer_id,omitempty"`
	CreatedAt        time.Time `json:"created_at"`
	UpdatedAt        time.Time `json:"updated_at"`
}

// AdminChatPhoneMapping stores the MAX chat_id of a tenant-admin phone
// number, scoped to the sender account (tenant_accounts.id) that owns that
// chat. It is deliberately separate from ChatPhoneMapping: the same phone may
// simultaneously be a campaign target (chat_phone_mappings) and the tenant
// admin phone (here), and those are different relations.
type AdminChatPhoneMapping struct {
	ID              uuid.UUID `json:"id"`
	TenantID        uuid.UUID `json:"tenant_id"`
	TenantAccountID uuid.UUID `json:"tenant_account_id"`
	PhoneNormalized string    `json:"phone_normalized"`
	ChatID          string    `json:"chat_id"`
	MessengerType   string    `json:"messenger_type"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}

type TenantDailyQuota struct {
	TenantID          uuid.UUID  `json:"tenant_id"`
	QuotaDate         time.Time  `json:"quota_date"`
	ColdLimit         int        `json:"cold_limit"`
	ColdUsed          int        `json:"cold_used"`
	WarmUsed          int        `json:"warm_used"`
	LastColdPublishAt *time.Time `json:"last_cold_publish_at,omitempty"`
	// LastWarmPublishAt tracks the last reserved warm slot independently of
	// cold: the warm interval must never reuse the cold timestamp.
	LastWarmPublishAt *time.Time `json:"last_warm_publish_at,omitempty"`
	CreatedAt         time.Time  `json:"created_at"`
	UpdatedAt         time.Time  `json:"updated_at"`
}

type PendingTargetForDosing struct {
	TargetID         uuid.UUID
	CampaignID       uuid.UUID
	TenantID         uuid.UUID
	ClientName       string
	PhoneNormalized  string
	MessageTemplate  string
	ChatID           string
	IsWarm           bool
	MessengerType    string
	AttachmentURL    *string
	AttachmentName   *string
	PreferredAccount *uuid.UUID // warm mapping account when known
	AttemptCount     int
}

type SendTaskPayload struct {
	TaskID          string  `json:"task_id"`
	CampaignID      string  `json:"campaign_id"`
	TenantID        string  `json:"tenant_id"`
	TenantAccountID string  `json:"tenant_account_id,omitempty"`
	AccountID       string  `json:"account_id,omitempty"` // UUID string; same as tenant_account_id (routing identity)
	Messenger       string  `json:"messenger"`
	MessengerType   string  `json:"messenger_type,omitempty"`
	Phone           string  `json:"phone"`
	MessageText     string  `json:"message_text"`
	UseChatID       bool    `json:"use_chat_id"`
	ChatID          string  `json:"chat_id,omitempty"`
	ContactType     string  `json:"contact_type,omitempty"`
	AttachmentURL   *string `json:"attachment_url,omitempty"`
	AttachmentName  *string `json:"attachment_name,omitempty"`
}

type TargetResult struct {
	TargetID        uuid.UUID  `json:"target_id"`
	CampaignID      uuid.UUID  `json:"campaign_id"`
	TenantID        uuid.UUID  `json:"tenant_id,omitempty"`
	TenantAccountID uuid.UUID  `json:"tenant_account_id,omitempty"`
	AccountID       string     `json:"account_id,omitempty"`
	PhoneNumber     string     `json:"phone_number"`
	Status          TaskStatus `json:"status"`
	ReplyText       *string    `json:"reply_text,omitempty"`
	ErrorCode       string     `json:"error_code,omitempty"`
	ErrorMessage    *string    `json:"error_message,omitempty"`
	Timestamp       time.Time  `json:"timestamp"`
	ChatID          string     `json:"chat_id,omitempty"`
	MessengerType   string     `json:"messenger_type,omitempty"`
}

func parseOptionalUUID(raw string) (uuid.UUID, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return uuid.Nil, nil
	}
	return uuid.Parse(raw)
}

// UnmarshalJSON accepts omitted/empty UUID fields from the worker
// (admin notify results send target_id="" which encoding/json rejects).
func (r *TargetResult) UnmarshalJSON(data []byte) error {
	var raw struct {
		TargetID        string     `json:"target_id"`
		CampaignID      string     `json:"campaign_id"`
		TenantID        string     `json:"tenant_id"`
		TenantAccountID string     `json:"tenant_account_id"`
		AccountID       string     `json:"account_id"`
		PhoneNumber     string     `json:"phone_number"`
		Status          TaskStatus `json:"status"`
		ReplyText       *string    `json:"reply_text"`
		ErrorCode       string     `json:"error_code"`
		ErrorMessage    *string    `json:"error_message"`
		Timestamp       time.Time  `json:"timestamp"`
		ChatID          string     `json:"chat_id"`
		MessengerType   string     `json:"messenger_type"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	var err error
	if r.TargetID, err = parseOptionalUUID(raw.TargetID); err != nil {
		return err
	}
	if r.CampaignID, err = parseOptionalUUID(raw.CampaignID); err != nil {
		return err
	}
	if r.TenantID, err = parseOptionalUUID(raw.TenantID); err != nil {
		return err
	}
	if r.TenantAccountID, err = parseOptionalUUID(raw.TenantAccountID); err != nil {
		return err
	}
	r.AccountID = raw.AccountID
	r.PhoneNumber = raw.PhoneNumber
	r.Status = raw.Status
	r.ReplyText = raw.ReplyText
	r.ErrorCode = raw.ErrorCode
	r.ErrorMessage = raw.ErrorMessage
	r.Timestamp = raw.Timestamp
	r.ChatID = raw.ChatID
	r.MessengerType = raw.MessengerType
	return nil
}

// New DTOs for tenant admin notifications
type ClientReplyInfo struct {
	UserPhone string    `json:"user_phone"`
	UserName  string    `json:"user_name"`
	Message   string    `json:"message"`
	Time      time.Time `json:"time"`
}

type TenantAdminNotificationTask struct {
	TenantPhone string `json:"tenant_phone"`
	TenantID    string `json:"tenant_id,omitempty"`
	// TenantAccountID is the sender account (tenant_accounts.id) that must send
	// this notification. It is required: a shared queue/worker must never send
	// (or persist a chat mapping for) another account's notification.
	TenantAccountID string            `json:"tenant_account_id,omitempty"`
	ChatID          string            `json:"chat_id,omitempty"`
	UseChatID       bool              `json:"use_chat_id,omitempty"`
	Replies         []ClientReplyInfo `json:"replies"`
}

type CampaignRepository interface {
	CreateCampaign(ctx context.Context, campaign *Campaign, targets []*CampaignTarget, outbox []*OutboxMessage) error
	GetCampaign(ctx context.Context, id uuid.UUID) (*Campaign, error)
	ListCampaigns(ctx context.Context, tenantID uuid.UUID) ([]*Campaign, error)
	UpdateCampaignStatus(ctx context.Context, id uuid.UUID, status CampaignStatus) error
	UpdateCampaign(ctx context.Context, campaign *Campaign) error
	GetCampaignTargets(ctx context.Context, campaignID uuid.UUID) ([]*CampaignTarget, error)
	GetCampaignTargetsWithStatus(ctx context.Context, campaignID uuid.UUID, statuses []TaskStatus) ([]*CampaignTarget, error)
	GetCampaignsByStatus(ctx context.Context, status CampaignStatus) ([]*Campaign, error)
	GetTargetsByStatus(ctx context.Context, campaignID uuid.UUID, status TaskStatus) ([]*CampaignTarget, error)
	UpdateTargetStatus(ctx context.Context, targetID uuid.UUID, status TaskStatus, lastError *string, sentAt *time.Time) (*Campaign, error)
	RegisterReply(ctx context.Context, campaignID uuid.UUID, phone string, text string, repliedAt time.Time) (*Campaign, error)
	CreateReply(ctx context.Context, reply *CampaignReply) error
	GetRepliesByCampaign(ctx context.Context, campaignID uuid.UUID) ([]*CampaignReply, error)
	GetTenantByID(ctx context.Context, tenantID uuid.UUID) (*Tenant, error)
	GetCampaignTargetByID(ctx context.Context, targetID uuid.UUID) (*CampaignTarget, error)
	GetActiveCampaignsReadyToStart(ctx context.Context) ([]*Campaign, error)
	StopCampaign(ctx context.Context, campaignID uuid.UUID) error
	// StartCampaign transitions a campaign from draft to processing.
	// The CampaignDoser then enqueues targets under per-tenant anti-ban limits.
	StartCampaign(ctx context.Context, campaignID uuid.UUID) error
	UpsertChatPhoneMapping(ctx context.Context, mapping *ChatPhoneMapping) error
	GetChatPhoneMappingByChatID(ctx context.Context, chatID string) (*ChatPhoneMapping, error)
	GetChatPhoneMappingByPhone(ctx context.Context, tenantID uuid.UUID, phone string, messengerType string) (*ChatPhoneMapping, error)
	UpsertAdminChatMapping(ctx context.Context, chatID string, tenantID, tenantAccountID uuid.UUID, phone string, messengerType string) error
	// GetAdminChatPhoneMappingByPhone always scopes the lookup to the sender
	// account, so the same admin phone resolves independently per account.
	GetAdminChatPhoneMappingByPhone(ctx context.Context, tenantID, tenantAccountID uuid.UUID, phone string, messengerType string) (*AdminChatPhoneMapping, error)
	CountMappedPhones(ctx context.Context, tenantID uuid.UUID, messengerType string, phones []string) (int, error)
	GetTenantsWithProcessingCampaigns(ctx context.Context) ([]uuid.UUID, error)
	GetOrCreateTenantDailyQuota(ctx context.Context, tenantID uuid.UUID, quotaDate time.Time, coldMin, coldMax int) (*TenantDailyQuota, error)
	GetNextPendingWarmTarget(ctx context.Context, tenantID uuid.UUID) (*PendingTargetForDosing, error)
	GetNextPendingColdTarget(ctx context.Context, tenantID uuid.UUID) (*PendingTargetForDosing, error)
	CreateDosedOutboxMessage(ctx context.Context, tenantID uuid.UUID, eventType string, payload []byte, publishAt time.Time) error
	// AssignAccountAndEnqueueTarget persists the selected account on the target,
	// increments account daily usage, and inserts a new outbox row (never deletes old ones).
	// Returns (true, nil) when a new attempt is created; (false, nil) when the target
	// is no longer eligible (already in-flight or terminal — no outbox or slot consumed).
	AssignAccountAndEnqueueTarget(ctx context.Context, targetID, tenantID, accountID uuid.UUID, eventType string, payload []byte, publishAt time.Time) (dosed bool, err error)
	ListAssignableTenantAccounts(ctx context.Context, tenantID uuid.UUID, quotaDate time.Time, now time.Time) ([]*TenantAccount, error)
	GetTenantAccountByID(ctx context.Context, accountID uuid.UUID) (*TenantAccount, error)
	GetTenantAccountByKey(ctx context.Context, tenantID uuid.UUID, accountKey string) (*TenantAccount, error)
	MarkAccountCooldown(ctx context.Context, accountID uuid.UUID, until time.Time) error
	MarkTargetRetryPending(ctx context.Context, targetID uuid.UUID, errorCode, errorMessage string, nextAttemptAt time.Time, maxAttempts int) (retried bool, err error)
	// ApplyRetryableFailure atomically cools down the account (when session-health)
	// and moves the target to retry_pending. Idempotent if already retry_pending/failed.
	ApplyRetryableFailure(ctx context.Context, targetID, accountID uuid.UUID, errorCode, errorMessage string, nextAttemptAt, cooldownUntil time.Time, maxAttempts int) (retried bool, err error)
	MarkTargetDeliveryUnknown(ctx context.Context, targetID uuid.UUID, errorCode, errorMessage string) error
	DeferRetryTargetsWithoutAccounts(ctx context.Context, tenantID uuid.UUID, nextAttemptAt time.Time) error
	// TryReserveColdSlot atomically takes a cold send slot if the daily limit
	// and minInterval have been satisfied. Returns false when the tenant must wait.
	TryReserveColdSlot(ctx context.Context, tenantID uuid.UUID, quotaDate time.Time, at time.Time, minInterval time.Duration) (bool, error)
	// TryReserveWarmSlot atomically takes a warm send slot if warmDailyLimit
	// is not exhausted and minInterval has passed since the previous warm
	// send (the first warm send of the day is allowed immediately). It claims
	// the time slot only: warm_used is incremented separately (after the
	// task actually reaches the outbox). Returns false when the tenant must wait.
	TryReserveWarmSlot(ctx context.Context, tenantID uuid.UUID, quotaDate time.Time, at time.Time, minInterval time.Duration, warmDailyLimit int) (bool, error)
	IncrementWarmUsed(ctx context.Context, tenantID uuid.UUID, quotaDate time.Time) error
}

type OutboxRepository interface {
	GetPendingMessages(ctx context.Context, limit int) ([]*OutboxMessage, error)
	MarkAsProcessed(ctx context.Context, id uuid.UUID) error
}

type BlocklistRepository interface {
	AddBlockedRecipient(ctx context.Context, tenantID uuid.UUID, phoneNormalized string) error
	ListBlockedRecipients(ctx context.Context) ([]*BlockedRecipient, error)
}
