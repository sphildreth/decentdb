# Documentation

This directory contains the DecentDB documentation site built with [MkDocs](https://www.mkdocs.org/) and [Material for MkDocs](https://squidfunk.github.io/mkdocs-material/).

## Local Development

### Prerequisites

```bash
python -m pip install --upgrade pip
pip install -r docs/requirements.txt
```

### Serve Locally

```bash
mkdocs serve
```

The site will be available at http://127.0.0.1:8000

### Build

```bash
mkdocs build
```

Output goes to `site/` directory.

## Deployment

Documentation is automatically deployed to GitHub Pages when changes are pushed to the `main` branch.

The live site is at: https://decentdb.org

## Custom Domain

The site uses the custom domain `https://decentdb.org`. `docs/CNAME` already
contains `decentdb.org`, and GitHub Pages is configured for the domain; no
per-deployment action is required.

If the domain changes, update `docs/CNAME`, configure DNS with the domain
provider (an `@` A record to the GitHub Pages IPs or a `www` CNAME to
`sphildreth.github.io`), and update the custom domain in the GitHub repository
settings.

## Structure

- `index.md` - Home page
- `getting-started/` - Installation and quick start guides
- `user-guide/` - SQL reference, data types, local security, performance tuning
- `api/` - API documentation (Rust API, CLI reference)
- `architecture/` - Technical documentation
- `development/` - Building, testing, contributing
- `design/` - Design documents (PRD, SPEC, ADRs)
- `about/` - License, changelog

## Adding Content

1. Create new `.md` files in appropriate directories
2. Update `mkdocs.yml` nav section to add to table of contents
3. Use Material for MkDocs features like admonitions, tabs, etc.

## Style Guide

- Use sentence case for headings
- Include code examples for all features
- Cross-reference related documentation
- Keep line length under 100 characters for readability
