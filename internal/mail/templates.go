package mail

import "fmt"

// The messages ObserveFlow sends. Links are complete URLs built by the caller.

func VerifyEmail(to, name, link string) Message {
	return Message{To: to, Subject: "Verify your email address for ObserveFlow", Text: fmt.Sprintf(`Hi %s,

Confirm that this is your email address by opening this link within 24 hours:

%s

If you did not create an ObserveFlow account, you can ignore this message.
`, name, link)}
}

func ResetPassword(to, name, link string) Message {
	return Message{To: to, Subject: "Reset your ObserveFlow password", Text: fmt.Sprintf(`Hi %s,

Someone asked to reset the password of your ObserveFlow account. To choose a new password, open this link within one hour:

%s

If it was not you, ignore this message; your password stays the same.
`, name, link)}
}

func Invitation(to, inviter, org, role, link string) Message {
	return Message{To: to, Subject: fmt.Sprintf("%s invited you to %s on ObserveFlow", inviter, org), Text: fmt.Sprintf(`%s invited you to join %s on ObserveFlow as %s.

Accept the invitation within 7 days:

%s
`, inviter, org, role, link)}
}

func PasswordChanged(to, name string) Message {
	return Message{To: to, Subject: "Your ObserveFlow password was changed", Text: fmt.Sprintf(`Hi %s,

The password of your ObserveFlow account was just changed, and your other sessions were signed out.

If you did not do this, reset your password right away and tell an administrator of your organization.
`, name)}
}
