package mailarchive

import (
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strings"

	"golang.org/x/net/html"
)

var metaRefreshRe = regexp.MustCompile(`(?i)^\s*(\d+)\s*(?:;\s*url\s*=\s*(.*?))?\s*$`)

type IndexEntry struct {
	Hash     string
	Date     string // Display date as printed on the page, e.g. "Aug 29 2024"
	Subject  string
	FromName string
}

type DateIndexResult struct {
	Entry       []IndexEntry
	DidRedirect bool
}

func ParseDateIndex(page string) ([]IndexEntry, error) {
	doc, err := html.Parse(strings.NewReader(page))
	if err != nil {
		return nil, fmt.Errorf("mailarchive: parse date index: %w", err)
	}

	container := findElement(doc, func(node *html.Node) bool {
		return node.Data == "ul" && hasClass(node, "static-index")
	})
	if container == nil {
		return nil, fmt.Errorf("mailarchive: parse date index: ul.static-index not found - possible page format change?")
	}

	var date string
	var entries []IndexEntry

	for child := container.FirstChild; child != nil; child = child.NextSibling {
		if child.Type != html.ElementNode {
			continue
		}

		if child.Data == "strong" {
			date = textContent(child)
			continue
		}

		anchor := findElement(child, func(n *html.Node) bool { return n.Data == "a" })
		emphasize := findElement(child, func(n *html.Node) bool { return n.Data == "em" })

		if anchor == nil || emphasize == nil {
			continue
		}

		entries = append(entries, IndexEntry{
			Date:     date,
			FromName: textContent(emphasize),
			Hash:     attr(anchor, "id"),
			Subject:  textContent(anchor),
		})
	}

	return entries, nil
}

func GetRedirectUrl(page string) (string, bool) {
	doc, err := html.Parse(strings.NewReader(page))

	if err != nil {
		return "", false
	}

	meta := findElement(doc, func(n *html.Node) bool {
		if n.Data != "meta" {
			return false
		}

		for _, a := range n.Attr {
			if strings.EqualFold(a.Key, "http-equiv") && strings.EqualFold(a.Val, "refresh") {
				return true
			}
		}

		return false
	})

	if meta == nil {
		return "", false
	}

	content := attr(meta, "content")

	m := metaRefreshRe.FindStringSubmatch(content)
	if m == nil {
		return "", false
	}

	target := unquote(m[2])
	if target == "" {
		return "", false
	}

	ref, err := url.Parse(target)
	if err != nil {
		return "", false
	}

	base, err := url.Parse(BASE)
	if err != nil {
		return "", false
	}

	return base.ResolveReference(ref).String(), true
}

func findElement(node *html.Node, pred func(*html.Node) bool) *html.Node {
	if node.Type == html.ElementNode && pred(node) {
		return node
	}

	for c := node.FirstChild; c != nil; c = c.NextSibling {
		if found := findElement(c, pred); found != nil {
			return found
		}
	}

	return nil
}

func hasClass(node *html.Node, class string) bool {
	for _, attr := range node.Attr {
		if attr.Key == "class" {
			if slices.Contains(strings.Fields(attr.Val), class) {
				return true
			}
		}
	}

	return false
}

func textContent(n *html.Node) string {
	var b strings.Builder

	var walk func(*html.Node)
	walk = func(node *html.Node) {
		if node.Type == html.TextNode {
			b.WriteString(node.Data)
		}

		for c := node.FirstChild; c != nil; c = c.NextSibling {
			walk(c)
		}
	}

	walk(n)

	return b.String()
}

func attr(n *html.Node, key string) string {
	for _, a := range n.Attr {
		if a.Key == key {
			return a.Val
		}
	}

	return ""
}

func unquote(value string) string {
	t := strings.TrimSpace(value)

	if len(t) >= 2 && (t[0] == '\'' || t[0] == '"') && t[len(t)-1] == t[0] {
		return t[1 : len(t)-1]
	}

	return t
}
