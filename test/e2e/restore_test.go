//go:build e2e

package e2e

import (
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/Tim275/restoretest-operator/test/utils"
)

// The tests need the cluster from setup.sh and a running operator.

const (
	ready       = `jsonpath={.status.conditions[?(@.type=="Ready")].status}`
	complete    = `jsonpath={.status.conditions[?(@.type=="Complete")].status}`
	reason      = `jsonpath={.status.conditions[0].reason}`
	message     = `jsonpath={.status.conditions[0].message}`
	rows        = `jsonpath={range .status.databases[*]}{.name}={.rows} {end}`
	names       = `jsonpath={.items[*].metadata.name}`
	clusters    = "clusters.postgresql.cnpg.io"
	pgBackups   = "backups.postgresql.cnpg.io"
	restoration = 10 * time.Minute
)

// only skips a test whose part is not in E2E. Empty means all.
func only(part string) {
	parts := strings.Fields(os.Getenv("E2E"))
	if len(parts) > 0 && !slices.Contains(parts, part) {
		Skip(part + " is not installed")
	}
}

func kubectl(args ...string) string {
	GinkgoHelper()
	out, err := utils.Run(exec.Command("kubectl", args...))
	Expect(err).NotTo(HaveOccurred())
	return strings.TrimSpace(out)
}

// becomes waits until kubectl prints what we want.
func becomes(want string, limit time.Duration, args ...string) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		out, err := utils.Run(exec.Command("kubectl", args...))
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(strings.TrimSpace(out)).To(Equal(want))
	}, limit, 2*time.Second).Should(Succeed())
}

func restorePostgres() {
	only("postgres")
	By("filling two databases")
	kubectl("apply", "-f", "test/e2e/testdata/postgres.yaml")
	becomes("True", 5*time.Minute, "get", clusters, "source", "-o", ready)
	psql := func(args ...string) {
		GinkgoHelper()
		kubectl(append([]string{"exec", "source-1", "-c", "postgres", "--", "psql", "-v", "ON_ERROR_STOP=1"}, args...)...)
	}
	psql("-d", "app", "-c", "CREATE TABLE users AS SELECT generate_series(1, 3) AS id")
	psql("-c", "CREATE DATABASE shop")
	psql("-d", "shop", "-c", "CREATE TABLE orders AS SELECT generate_series(1, 5) AS id")

	By("taking a backup")
	kubectl("apply", "-f", "test/e2e/testdata/postgres-backup.yaml")
	becomes("completed", 5*time.Minute, "get", pgBackups, "source", "-o", "jsonpath={.status.phase}")

	By("restoring it")
	kubectl("apply", "-f", "test/e2e/testdata/postgres-restoretests.yaml")
	becomes("Passed", restoration, "get", "restoretest", "good", "-o", reason)
	becomes("CheckFailed", restoration, "get", "restoretest", "bad", "-o", reason)
	Expect(kubectl("get", "restoretest", "good", "-o", rows)).To(Equal("app=3 postgres=0 shop=5"))

	By("leaving only the source behind")
	becomes("source", 2*time.Minute, "get", clusters, "-o", names)
	becomes("source-1", 2*time.Minute, "get", "pvc", "-l", "cnpg.io/cluster", "-o", names)
}

func restoreMariaDB() {
	only("mariadb")
	By("filling two databases")
	kubectl("apply", "-f", "test/e2e/testdata/mariadb.yaml")
	becomes("True", 5*time.Minute, "get", "mariadb", "mariadb", "-o", ready)
	shell := func(script string, args ...string) {
		GinkgoHelper()
		kubectl(append([]string{"exec", "mariadb-0", "-c", "mariadb", "--", "sh", "-c", script, "sh"}, args...)...)
	}
	const sql = `MYSQL_PWD="$MARIADB_ROOT_PASSWORD" exec mariadb -uroot -e "$1"`
	shell(sql, "CREATE DATABASE `shop-eu`; USE `shop-eu`; CREATE TABLE `order items` AS SELECT seq AS id FROM seq_1_to_5;"+
		"CREATE DATABASE wiki; USE wiki; CREATE TABLE pages ENGINE=MyISAM AS SELECT seq AS id FROM seq_1_to_3; FLUSH TABLES")

	By("taking a healthy backup and one with a broken table")
	kubectl("apply", "-f", "test/e2e/testdata/mariadb-backup.yaml")
	becomes("True", 5*time.Minute, "get", "physicalbackup", "healthy", "-o", complete)
	shell("printf broken > /var/lib/mysql/wiki/pages.MYD")
	kubectl("apply", "-f", "test/e2e/testdata/mariadb-backup-corrupt.yaml")
	becomes("True", 5*time.Minute, "get", "physicalbackup", "corrupt", "-o", complete)

	By("restoring both")
	kubectl("apply", "-f", "test/e2e/testdata/mariadb-restoretests.yaml")
	becomes("Passed", restoration, "get", "restoretest", "mariadb-healthy", "-o", reason)
	becomes("CheckFailed", restoration, "get", "restoretest", "mariadb-corrupt", "-o", reason)
	Expect(kubectl("get", "restoretest", "mariadb-healthy", "-o", rows)).To(Equal("shop-eu=5 wiki=3"))
	Expect(kubectl("get", "restoretest", "mariadb-corrupt", "-o", message)).To(HavePrefix("wiki: wiki.pages"))

	By("leaving only the source behind")
	becomes("mariadb", 2*time.Minute, "get", "mariadb", "-o", names)
	becomes("storage-mariadb-0", 2*time.Minute, "get", "pvc", "-l", "app.kubernetes.io/name=mariadb", "-o", names)
}

func restoreVelero() {
	only("velero")
	const (
		restores = "restores.velero.io"
		// the source and everything restored from it use this class, which keeps its volumes
		volumes = `jsonpath={.items[?(@.spec.storageClassName=="retained")].spec.claimRef.namespace}`
	)
	nothingLeft := func() {
		GinkgoHelper()
		becomes("", 5*time.Minute, "get", restores, "-n", "velero", "-o", names)
		becomes("", time.Minute, "get", "namespaces", "-l", "restoretest.timourhomelab.org/uid", "-o", names)
		becomes("wiki", time.Minute, "get", "pv", "-o", volumes)
	}

	By("saving a volume")
	kubectl("apply", "-f", "test/e2e/testdata/velero.yaml")
	kubectl("wait", "pod/wiki", "-n", "wiki", "--for=condition=Ready", "--timeout=3m")
	kubectl("apply", "-f", "test/e2e/testdata/velero-backup.yaml")
	becomes("Completed", 10*time.Minute, "get", "backups.velero.io", "nightly-1", "-n", "velero", "-o", "jsonpath={.status.phase}")

	By("restoring it")
	kubectl("apply", "-f", "test/e2e/testdata/velero-restoretest-volumes.yaml")
	becomes("Passed", restoration, "get", "restoretest", "volumes", "-n", "velero", "-o", reason)
	Expect(kubectl("get", "restoretest", "volumes", "-n", "velero", "-o",
		`jsonpath={range .status.volumes[*]}{.namespace}/{.name}={.bytes}{end}`)).To(Equal("wiki/data=1000000"))

	By("looking into the volume")
	becomes("CheckFailed", restoration, "get", "restoretest", "content", "-n", "velero", "-o", reason)
	Expect(kubectl("get", "restoretest", "content", "-n", "velero", "-o", message)).To(
		Equal("wiki/data: check ended with exit code 3: no title in /data/pages"))

	By("leaving only the source behind")
	nothingLeft()
	Expect(kubectl("get", "restoretest", "volumes", "-n", "velero", "-o", "jsonpath={.metadata.generation}")).To(
		Equal("1"), "the operator changed the spec")

	By("keeping the operator out of other namespaces")
	_, err := utils.Run(exec.Command("kubectl", "run", "intruder", "--image=docker.io/library/busybox:1.37", "-n", "default",
		"--as=system:serviceaccount:"+namespace+":"+serviceAccountName))
	Expect(err).To(MatchError(ContainSubstring("scratch namespaces only")))

	By("deleting a test while it restores")
	kubectl("apply", "-f", "test/e2e/testdata/velero-restoretest-deleted.yaml")
	becomes("restore.velero.io/deleted-restore", 2*time.Minute, "get", restores, "deleted-restore", "-n", "velero", "-o", "name")
	kubectl("delete", "restoretest", "deleted", "-n", "velero", "--timeout=10m")
	nothingLeft()
}
