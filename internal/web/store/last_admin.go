package store

import "context"

// ErrLastAdmin is the message for an action that would leave no enabled admin account.
const ErrLastAdmin = "this is the last enabled admin account: create or enable another admin first (otherwise nobody could manage users and settings)"

// IsLastActiveAdmin reports whether u is an enabled admin and no other enabled admin exists. Disabling,
// deleting or demoting such an account would leave nobody able to sign in as admin.
func IsLastActiveAdmin(ctx context.Context, st Store, u User) (bool, error) {
	if u.Role != RoleAdmin || u.Disabled {
		return false, nil
	}
	users, err := st.ListUsers(ctx)
	if err != nil {
		return false, err
	}
	for _, o := range users {
		if o.ID != u.ID && o.Role == RoleAdmin && !o.Disabled {
			return false, nil
		}
	}
	return true, nil
}
