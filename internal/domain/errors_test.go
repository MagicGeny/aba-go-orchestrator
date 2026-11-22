package domain

import "testing"

func TestClassifyErrorCode(t *testing.T) {
	cases := []struct {
		code string
		want ErrorDisposition
	}{
		{ErrorCodeUserNotFoundByPhone, DispositionFinal},
		{ErrorCodeInvalidPhone, DispositionFinal},
		{ErrorCodeBlockedRecipient, DispositionFinal},
		{ErrorCodeSessionExpired, DispositionRetryable},
		{ErrorCodeWorkerUnavailable, DispositionRetryable},
		{ErrorCodeMaxUIError, DispositionRetryable},
		{ErrorCodeBrowserError, DispositionRetryable},
		{ErrorCodeDeliveryUnknown, DispositionUnknown},
		{"", DispositionFinal},
		{"SOMETHING_ELSE", DispositionFinal},
	}
	for _, tc := range cases {
		if got := ClassifyErrorCode(tc.code); got != tc.want {
			t.Fatalf("ClassifyErrorCode(%q)=%s want %s", tc.code, got, tc.want)
		}
	}
}

func TestTenantAccountIsAssignable(t *testing.T) {
	a := &TenantAccount{Status: AccountStatusActive, DailyLimit: 2, UsedToday: 2}
	if a.IsAssignable(a.CreatedAt) {
		t.Fatal("exhausted account should not be assignable")
	}
	a.UsedToday = 1
	if !a.IsAssignable(a.CreatedAt) {
		t.Fatal("active account with remaining quota should be assignable")
	}
	a.Status = AccountStatusDisabled
	if a.IsAssignable(a.CreatedAt) {
		t.Fatal("disabled account should not be assignable")
	}
}
