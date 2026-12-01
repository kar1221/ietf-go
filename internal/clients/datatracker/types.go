package datatracker

type TastypieMeta struct {
	Limit      int     `json:"limit"`
	Next       *string `json:"next"`
	Offset     int     `json:"offset"`
	Previous   *string `json:"previous"`
	TotalCount int     `json:"total_count"`
}

type TastypieResponse[T any] struct {
	Meta    TastypieMeta `json:"meta"`
	Objects []T          `json:"objects"`
}
