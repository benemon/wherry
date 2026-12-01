package main

// docsSite is where wherry's docs are published; every URL the CLI prints is one of its pages.
const docsSite = "https://benemon.github.io/wherry/"

// docLink is a section of wherry's docs: the page, docs/<page>.md, and the explicit {#anchor} of its heading.
type docLink struct {
	page, anchor string
}

// credentialSources is install-host's section on credential sources, which links each catalog agent's own
// authentication docs.
var credentialSources = docLink{"install-host", "credential-sources"}

// docLinks are the sections the CLI links to; a test finds each heading in docs.
var docLinks = []docLink{credentialSources}

func docURL(link docLink) string {
	return docsSite + link.page + "#" + link.anchor
}
