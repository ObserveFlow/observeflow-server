package httpapi

type authLevel int

const (
	public authLevel = iota
	session
)
