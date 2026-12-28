// Package spark provides Bruin's ADBC Spark SQL platform and shared utilities
// for Spark-based execution environments such as EMR Serverless and Dataproc
// Serverless.
package spark

import (
	"archive/zip"
	"io"
	"io/fs"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// BruinExcludes contains files that should be excluded from Spark context packages.
var BruinExcludes = []string{
	"README.md",
	".bruin.yml",
	"pipeline.yml",
	"pipeline.yaml",
}

// SecretFileExcludes contains case-insensitive regex patterns, matched against the
// slash-separated file path, for files that commonly hold credentials. They are
// never uploaded with Spark context packages, even when they live in the repository
// (e.g. git-ignored local secrets).
var SecretFileExcludes = []*regexp.Regexp{
	regexp.MustCompile(`(^|/)\.bruin(\.[^/]+)?\.ya?ml$`),
	regexp.MustCompile(`(^|/)\.env(\.[^/]+)?$`),
	regexp.MustCompile(`\.(pem|key|p12|pfx|jks|keystore)$`),
	regexp.MustCompile(`(^|/)id_(rsa|dsa|ecdsa|ed25519)[^/]*$`),
	regexp.MustCompile(`(^|/)\.(netrc|pgpass|git-credentials)$`),
	regexp.MustCompile(`credentials`),
}

// DirExcludes contains regex patterns for directories that should be excluded from Spark context packages.
var DirExcludes = []*regexp.Regexp{
	regexp.MustCompile(`(^|[/\\])\.venv([/\\]|$)`),
	regexp.MustCompile(`(^|[/\\])venv([/\\]|$)`),
	regexp.MustCompile(`^logs([/\\]|$)`),
	regexp.MustCompile(`^\.git([/\\]|$)`),
	regexp.MustCompile(`(^|[/\\])\.(ssh|aws|gnupg)([/\\]|$)`),
}

// Exclude returns true if the given path should be excluded from packaging.
// Secret file patterns only apply to files, so that directories such as a
// `credentials/` Python package are still packaged.
func Exclude(path string, isDir bool) bool {
	fileName := filepath.Base(path)
	if slices.Contains(BruinExcludes, fileName) {
		return true
	}

	if !isDir && isSecretFile(path) {
		return true
	}

	for _, re := range DirExcludes {
		if re.MatchString(path) {
			return true
		}
	}
	return false
}

// PackageContext creates a zip archive from the given filesystem, suitable for Spark execution.
// It's a modified version of zip.AddFS() with:
//   - Exclusion of Bruin configuration files, credential files and virtual environments
//   - Automatic creation of __init__.py files in directories for Python package support
//
// Spark requires directories to contain __init__.py to be treated as packages.
func PackageContext(zw *zip.Writer, context fs.FS) error {
	return fs.WalkDir(context, ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if Exclude(name, d.IsDir()) {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			// spark will refuse to treat a directory as a package
			// if it doesn't contain __init__.py
			zw.CreateHeader(&zip.FileHeader{ //nolint
				Name: path.Join(name, "__init__.py"),
			})
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		h, err := zip.FileInfoHeader(info)
		if err != nil {
			return err
		}
		h.Name = name
		h.Method = zip.Deflate
		fw, err := zw.CreateHeader(h)
		if err != nil {
			return err
		}
		f, err := context.Open(name)
		if err != nil {
			return err
		}
		defer f.Close()
		_, err = io.Copy(fw, f)
		return err
	})
}

func isSecretFile(filePath string) bool {
	name := strings.ToLower(filepath.ToSlash(filePath))
	// Python modules are code, not credential stores (e.g. credentials.py).
	if strings.HasSuffix(name, ".py") {
		return false
	}
	for _, re := range SecretFileExcludes {
		if re.MatchString(name) {
			return true
		}
	}
	return false
}
