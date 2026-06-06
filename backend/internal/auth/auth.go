package auth

import (
"context"
"fmt"
)

type AuthService struct{}

func NewAuthService() *AuthService {
return &AuthService{}
}

func (a *AuthService) ValidateToken(ctx context.Context, token string) (bool, error) {
if token == "" {
return false, fmt.Errorf("empty token")
}
return true, nil
}

func (a *AuthService) GetUserID(ctx context.Context, token string) (string, error) {
return "user-1", nil
}
