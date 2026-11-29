package main

import (
	"fmt"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"strand/internal/exitcode"
	"strand/internal/web"
	"strand/internal/web/store"
)

// strand web token create|list|revoke: per-user API tokens from the host, e.g. the first token of an automation
// before anyone signs in to the console. Same rules as the console and POST /api/v2/account/tokens.

func newWebTokenCreateCmd() *cobra.Command {
	var user, name, desc, role string
	var days int
	cmd := &cobra.Command{
		Use:   "create --user <username> --name <name>",
		Short: "Create an API token for a user (printed once)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			st, err := getCLIStore(cmd)
			if err != nil {
				return err
			}
			defer st.Close()
			owner, ok, err := st.GetUser(cmd.Context(), strings.TrimSpace(user))
			if err != nil || !ok {
				return exitcode.New("user_not_found", exitcode.InvalidSyntax, fmt.Sprintf("user %q not found", user), nil)
			}
			tok, secret, err := web.IssueToken(cmd.Context(), st, owner, "cli", web.TokenRequest{Name: name, Description: desc, Role: store.Role(role), ExpiresInDays: days}, time.Now())
			if err != nil {
				return exitcode.New("invalid_syntax", exitcode.InvalidSyntax, err.Error(), err)
			}
			fmt.Fprintln(cmd.OutOrStdout(), secret)
			r := string(tok.Role)
			if r == "" {
				r = string(owner.Role) + " (user's role)"
			}
			fmt.Fprintf(cmd.ErrOrStderr(), "token %d %q for %s, role %s, expires %s; printed once, only its sha256 is stored. Use: Authorization: Bearer <token>\n",
				tok.ID, tok.Name, owner.Username, r, tok.ExpiresAt.UTC().Format(time.RFC3339))
			return nil
		},
	}
	cmd.Flags().StringVar(&user, "user", "", "owner of the token (required)")
	cmd.Flags().StringVar(&name, "name", "", "token name (required)")
	cmd.Flags().StringVar(&desc, "description", "", "what uses the token")
	cmd.Flags().StringVar(&role, "role", "", "cap: viewer | operator | admin (at most the user's role; default the user's role)")
	cmd.Flags().IntVar(&days, "expires-in-days", web.TokenDefaultDays, fmt.Sprintf("lifetime in days (1-%d)", web.TokenMaxDays))
	_ = cmd.MarkFlagRequired("user")
	_ = cmd.MarkFlagRequired("name")
	return cmd
}

func newWebTokenListCmd() *cobra.Command {
	var user string
	var all bool
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List API tokens (no secrets)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			st, err := getCLIStore(cmd)
			if err != nil {
				return err
			}
			defer st.Close()
			toks, err := st.ListAllTokens(cmd.Context())
			if err != nil {
				return err
			}
			now := time.Now()
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			fmt.Fprintln(tw, "ID\tUSER\tNAME\tPREFIX\tROLE\tEXPIRES\tLAST USED\tSTATE")
			for _, t := range toks {
				if user != "" && !strings.EqualFold(t.Username, user) {
					continue
				}
				state := "active"
				switch {
				case t.RevokedAt != nil:
					state = "revoked"
				case t.Expired(now):
					state = "expired"
				case t.ExpiresAt == nil:
					state = "active (no expiry)"
				}
				if !all && (state == "revoked" || state == "expired") {
					continue
				}
				exp, used, role := "never", "never", string(t.Role)
				if t.ExpiresAt != nil {
					exp = t.ExpiresAt.UTC().Format(time.RFC3339)
				}
				if t.LastUsedAt != nil {
					used = t.LastUsedAt.UTC().Format(time.RFC3339)
					if t.LastUsedIP != "" {
						used += " from " + t.LastUsedIP
					}
				}
				if role == "" {
					role = "(user's role)"
				}
				fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", t.ID, t.Username, t.Name, t.TokenPrefix, role, exp, used, state)
			}
			return tw.Flush()
		},
	}
	cmd.Flags().StringVar(&user, "user", "", "only this user's tokens")
	cmd.Flags().BoolVar(&all, "all", false, "include revoked and expired tokens")
	return cmd
}

func newWebTokenRevokeCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "revoke <token-id>",
		Short: "Revoke an API token",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := strconv.ParseInt(args[0], 10, 64)
			if err != nil || id <= 0 {
				return exitcode.New("invalid_syntax", exitcode.InvalidSyntax, "token id must be a positive integer (see `strand web token list`)", nil)
			}
			st, err := getCLIStore(cmd)
			if err != nil {
				return err
			}
			defer st.Close()
			tok, ok, err := st.GetUserToken(cmd.Context(), id)
			if err != nil {
				return err
			}
			if !ok {
				return exitcode.New("token_not_found", exitcode.InvalidSyntax, fmt.Sprintf("token %d not found", id), nil)
			}
			if err := st.RevokeUserToken(cmd.Context(), tok.ID, tok.UserID); err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "token %d %q of %s revoked\n", tok.ID, tok.Name, tok.Username)
			return nil
		},
	}
}
