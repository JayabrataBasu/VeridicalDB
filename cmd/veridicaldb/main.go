// VeridicalDB - A modern, embeddable database engine
// Main entry point for the database server

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/internal/build"
	"github.com/JayabrataBasu/VeridicalDB/internal/cli"
	"github.com/JayabrataBasu/VeridicalDB/internal/tui"
	"github.com/JayabrataBasu/VeridicalDB/pkg/auth"
	"github.com/JayabrataBasu/VeridicalDB/pkg/backup"
	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/config"
	"github.com/JayabrataBasu/VeridicalDB/pkg/engine"
	"github.com/JayabrataBasu/VeridicalDB/pkg/log"
	"github.com/JayabrataBasu/VeridicalDB/pkg/observability"
	"github.com/JayabrataBasu/VeridicalDB/pkg/pgwire"
	"github.com/JayabrataBasu/VeridicalDB/pkg/storage"
	"github.com/JayabrataBasu/VeridicalDB/pkg/vacuum"
	"github.com/JayabrataBasu/VeridicalDB/pkg/wal"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/spf13/cobra"
)

var (
	cfgFile      string
	useTUI       bool
	serveNetwork bool
	createDB     bool
)

func main() {
	rootCmd := &cobra.Command{
		Use:     "veridicaldb",
		Version: build.Full(),
		Short:   "VeridicalDB - A modern database engine",
		Long: `VeridicalDB is a full-featured database engine supporting both
row-based and columnar storage, MVCC transactions, and SQL queries.

Create a database in ./data, and veridicaldb.yaml:
  veridicaldb init

Start the server, for psql and other PostgreSQL clients:
  veridicaldb --serve

Start the interactive shell, without a server:
  veridicaldb

Start with TUI instead of REPL:
  veridicaldb --tui

Start with a specific config file:
  veridicaldb --config /path/to/config.yaml`,
		Run: runServer,
	}

	// Global flags
	rootCmd.PersistentFlags().StringVarP(&cfgFile, "config", "c", "", "config file path (default ./veridicaldb.yaml, if it exists)")
	rootCmd.Flags().BoolVarP(&useTUI, "tui", "t", false, "use Terminal User Interface instead of REPL")
	rootCmd.Flags().BoolVarP(&serveNetwork, "serve", "s", false, "start the PostgreSQL wire-protocol network server (with /metrics, /health, /ready, /live, and pprof) instead of the REPL/TUI")

	rootCmd.Flags().BoolVar(&createDB, "init", false, "create the database first if there is none, for containers and services")

	// Version command
	rootCmd.AddCommand(&cobra.Command{
		Use:   "version",
		Short: "Print version information",
		Run: func(cmd *cobra.Command, args []string) {
			fmt.Printf("VeridicalDB %s\n", build.Full())
		},
	})

	// Init command - initialize a new database
	rootCmd.AddCommand(&cobra.Command{
		Use:   "init [directory]",
		Short: "Initialize a new database directory",
		Args:  cobra.MaximumNArgs(1),
		Run:   initDatabase,
	})

	// Backup commands
	backupCmd := &cobra.Command{
		Use:   "backup",
		Short: "Backup and restore operations",
	}

	// Base backup command
	var backupOutput string
	baseBackupCmd := &cobra.Command{
		Use:   "basebackup",
		Short: "Create a full base backup",
		Long: `Create a full base backup of the database.
The backup includes all data files and records the starting WAL position
for point-in-time recovery.

Examples:
  veridicaldb backup basebackup
  veridicaldb backup basebackup --output /backups/mybackup`,
		Run: func(cmd *cobra.Command, args []string) {
			runBaseBackup(cmd, args, backupOutput)
		},
	}
	baseBackupCmd.Flags().StringVarP(&backupOutput, "output", "o", "", "Output path for backup")
	backupCmd.AddCommand(baseBackupCmd)

	// List backups command
	backupCmd.AddCommand(&cobra.Command{
		Use:   "list",
		Short: "List all available backups",
		Run:   listBackups,
	})

	// Verify backup command
	backupCmd.AddCommand(&cobra.Command{
		Use:   "verify [backup-path]",
		Short: "Verify backup integrity",
		Args:  cobra.ExactArgs(1),
		Run:   verifyBackup,
	})

	// Prune command
	var pruneDryRun bool
	var pruneKeepBackups, pruneKeepDays int
	pruneCmd := &cobra.Command{
		Use:   "prune",
		Short: "Prune old backups and WAL archives",
		Long: `Remove old backups and WAL archives according to retention policy.

Examples:
  # Dry run to see what would be deleted
  veridicaldb backup prune --dry-run

  # Keep 7 backups and 30 days of history
  veridicaldb backup prune --keep-backups 7 --keep-days 30`,
		Run: func(cmd *cobra.Command, args []string) {
			runPrune(pruneDryRun, pruneKeepBackups, pruneKeepDays)
		},
	}
	pruneCmd.Flags().BoolVar(&pruneDryRun, "dry-run", false, "Show what would be deleted without actually deleting")
	pruneCmd.Flags().IntVar(&pruneKeepBackups, "keep-backups", 7, "Number of backups to keep")
	pruneCmd.Flags().IntVar(&pruneKeepDays, "keep-days", 30, "Days of backups to keep")
	backupCmd.AddCommand(pruneCmd)

	rootCmd.AddCommand(backupCmd)

	// Restore command
	var restoreTargetTime, restoreTargetLSN string
	var restoreArchiveDir string
	var restoreCommand string
	restoreCmd := &cobra.Command{
		Use:   "restore [base-backup-path] [target-dir]",
		Short: "Restore database from backup",
		Long: `Restore the database from a base backup with optional point-in-time recovery.

Examples:
  # Restore the database as it was when the backup was taken
  veridicaldb restore /backups/backup_20260106_120000.tar.gz /data/restored

  # Restore to the latest archived state
  veridicaldb restore /backups/backup_20260106_120000.tar.gz /data/restored \
    --target-time "$(date -u +%Y-%m-%dT%H:%M:%SZ)"

  # Restore to specific time (PITR)
  veridicaldb restore /backups/backup_20260106_120000.tar.gz /data/restored \
    --target-time "2026-01-06T15:30:00Z"

  # Restore to specific LSN
  veridicaldb restore /backups/backup_20260106_120000.tar.gz /data/restored \
    --target-lsn 1234567890`,
		Args: cobra.ExactArgs(2),
		Run: func(cmd *cobra.Command, args []string) {
			runRestore(cmd, args, restoreTargetTime, restoreTargetLSN, restoreArchiveDir, restoreCommand)
		},
	}
	restoreCmd.Flags().StringVar(&restoreTargetTime, "target-time", "", "Target time for PITR (RFC3339 format)")
	restoreCmd.Flags().StringVar(&restoreTargetLSN, "target-lsn", "", "Target LSN for PITR")
	restoreCmd.Flags().StringVar(&restoreArchiveDir, "archive-dir", "", "WAL archive directory (defaults to backup.archive_dir)")
	restoreCmd.Flags().StringVar(&restoreCommand, "restore-command", "", "Command to fetch archived WAL (use %f for filename and %p for destination path)")
	rootCmd.AddCommand(restoreCmd)

	// WAL archive command
	walCmd := &cobra.Command{
		Use:   "wal",
		Short: "WAL management operations",
	}

	walCmd.AddCommand(&cobra.Command{
		Use:   "archive",
		Short: "Archive current WAL segment",
		Run:   archiveWAL,
	})

	walCmd.AddCommand(&cobra.Command{
		Use:   "list",
		Short: "List archived WAL segments",
		Run:   listArchivedWAL,
	})

	rootCmd.AddCommand(walCmd)

	// Vacuum commands
	vacuumCmd := &cobra.Command{
		Use:   "vacuum",
		Short: "MVCC garbage collection and table maintenance",
	}

	var vacuumTable string
	var vacuumFull bool
	runVacuumCmd := &cobra.Command{
		Use:   "run",
		Short: "Run vacuum on tables",
		Long: `Run MVCC garbage collection to reclaim space from dead tuples.

Examples:
  # Vacuum all tables
  veridicaldb vacuum run

  # Vacuum a specific table
  veridicaldb vacuum run --table users

  # Full vacuum (more aggressive compaction)
  veridicaldb vacuum run --full`,
		Run: func(cmd *cobra.Command, args []string) {
			runVacuum(vacuumTable, vacuumFull)
		},
	}
	runVacuumCmd.Flags().StringVarP(&vacuumTable, "table", "t", "", "Specific table to vacuum (default: all tables)")
	runVacuumCmd.Flags().BoolVar(&vacuumFull, "full", false, "Run full vacuum with aggressive compaction")
	vacuumCmd.AddCommand(runVacuumCmd)

	vacuumCmd.AddCommand(&cobra.Command{
		Use:   "status",
		Short: "Show vacuum status and statistics",
		Run:   vacuumStatus,
	})

	rootCmd.AddCommand(vacuumCmd)

	if err := rootCmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func runServer(cmd *cobra.Command, args []string) {
	// Load configuration
	cfg, err := config.LoadFile(cfgFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error loading config: %v\n", err)
		os.Exit(1)
	}

	// Initialize logger
	log, err := log.NewFromConfig(cfg.Logging.Level, cfg.Logging.Format, cfg.Logging.Output)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error initializing logger: %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = log.Sync() }()

	log.Info("Starting VeridicalDB",
		"version", build.Version,
		"data_dir", cfg.Storage.DataDir,
		"port", cfg.Server.Port,
		"interface", func() string {
			switch {
			case useTUI:
				return "TUI"
			case serveNetwork:
				return "server"
			}
			return "REPL"
		}(),
	)

	// Validate data directory exists
	if err := prepareDataDir(cfg.Storage.DataDir, createDB, os.Stdout); err != nil {
		log.Error("Data directory validation failed", "error", err)
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		fmt.Fprintf(os.Stderr, "Run 'veridicaldb init' to create a new database\n")
		os.Exit(1)
	}

	// If TUI mode is requested, start the TUI instead of REPL
	if useTUI {
		runTUI(cfg, log)
		return
	}

	// If network-serve mode is requested, start the pgwire server instead of
	// the REPL/TUI.
	if serveNetwork {
		runPgServer(cfg, log)
		return
	}

	// Start the CLI REPL
	repl := cli.NewREPL(cfg, log)
	if err := repl.Run(); err != nil {
		log.Error("REPL error", "error", err)
		os.Exit(1)
	}
}

func initDatabase(cmd *cobra.Command, args []string) {
	dir := "./data"
	if len(args) > 0 {
		dir = args[0]
	}

	cfgPath := cfgFile
	if cfgPath == "" {
		cfgPath = config.DefaultFile
	}
	if err := initialize(dir, cfgPath, os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

// initialize creates a data directory with an admin user, and a configuration
// file unless there is one. Doing it again changes nothing.
func initialize(dir, cfgPath string, out io.Writer) error {
	say := func(format string, args ...any) { _, _ = fmt.Fprintf(out, format+"\n", args...) }
	if config.ValidateDataDir(dir) == nil {
		say("%s is already a database; it was not changed.", dir)
	} else if err := createDatabase(dir, out); err != nil {
		return err
	}

	switch err := config.CreateDefaultConfig(cfgPath, dir); {
	case errors.Is(err, os.ErrExist):
		cfg, err := config.LoadFile(cfgPath)
		if err != nil {
			return err
		}
		say("Using the existing configuration file %s", cfgPath)
		if filepath.Clean(cfg.Storage.DataDir) != filepath.Clean(dir) {
			say("Note: its storage.data_dir is %s, not %s", cfg.Storage.DataDir, dir)
		}
	case err != nil:
		return err
	default:
		say("Created the configuration file %s", cfgPath)
	}
	option := ""
	if cfgPath != config.DefaultFile {
		option = " --config " + cfgPath
	}
	say("Start the server with:  veridicaldb --serve%s", option)
	say("or a local shell with:  veridicaldb%s", option)
	return nil
}

// createDatabase creates a data directory with an admin user.
func createDatabase(dir string, out io.Writer) error {
	if err := config.InitDataDir(dir); err != nil {
		return err
	}
	_, password, err := auth.Create(dir)
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "Created a database in %s\n", dir)
	if password != "" {
		_, _ = fmt.Fprintf(out, "Created the user admin with the password: %s\nKeep it: it is not shown again.\n", password)
	}
	return nil
}

// prepareDataDir checks that dir is a data directory. If create is set and dir
// is missing or empty, it makes it one.
func prepareDataDir(dir string, create bool, out io.Writer) error {
	err := config.ValidateDataDir(dir)
	if err == nil || !create {
		return err
	}
	entries, readErr := os.ReadDir(dir)
	if readErr != nil && !os.IsNotExist(readErr) {
		return readErr
	}
	for _, entry := range entries {
		if entry.Name() != "lost+found" { // of a new volume
			return fmt.Errorf("%w, and it is not empty", err)
		}
	}
	return createDatabase(dir, out)
}

// runBaseBackup creates a base backup of the database.
func runBaseBackup(cmd *cobra.Command, args []string, output string) {
	// Some cobra command handlers don't use the cmd/args directly; explicitly ignore to satisfy linters.
	_ = cmd
	_ = args
	cfg, err := config.LoadFile(cfgFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error loading config: %v\n", err)
		os.Exit(1)
	}

	// Create backup manager
	backupCfg := &backup.Config{
		BackupDir:      cfg.Backup.BackupDir,
		ArchiveDir:     cfg.Backup.ArchiveDir,
		Compress:       cfg.Backup.Compress,
		RetentionDays:  cfg.Backup.RetentionDays,
		ArchiveCommand: cfg.Backup.ArchiveCommand,
		RestoreCommand: cfg.Backup.RestoreCommand,
	}
	mgr, err := backup.NewManager(backupCfg, cfg.Storage.DataDir, nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error creating backup manager: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("Creating base backup...")
	meta, err := mgr.CreateBaseBackup(output)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error creating backup: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("\nBackup completed successfully!\n")
	fmt.Printf("  ID:        %s\n", meta.ID)
	fmt.Printf("  Size:      %d bytes\n", meta.Size)
	fmt.Printf("  Start LSN: %d\n", meta.StartLSN)
	fmt.Printf("  End LSN:   %d\n", meta.EndLSN)
	fmt.Printf("  Duration:  %v\n", meta.EndTime.Sub(meta.StartTime))
	fmt.Printf("  Checksum:  %s\n", meta.Checksum[:16]+"...")
	if _, archiving, err := wal.ArchivedLSN(cfg.Storage.DataDir); err == nil && !archiving {
		fmt.Println("\nThe WAL is not being archived, so this backup can only be restored as it is.")
		fmt.Println("For point-in-time recovery, run 'veridicaldb wal archive' regularly, then take a new backup.")
	}
}

// listBackups shows all available backups.
func listBackups(cmd *cobra.Command, args []string) {
	cfg, err := config.LoadFile(cfgFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error loading config: %v\n", err)
		os.Exit(1)
	}

	backupCfg := &backup.Config{
		BackupDir:      cfg.Backup.BackupDir,
		ArchiveDir:     cfg.Backup.ArchiveDir,
		Compress:       cfg.Backup.Compress,
		RetentionDays:  cfg.Backup.RetentionDays,
		ArchiveCommand: cfg.Backup.ArchiveCommand,
		RestoreCommand: cfg.Backup.RestoreCommand,
	}
	mgr, err := backup.NewManager(backupCfg, cfg.Storage.DataDir, nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}

	backups, err := mgr.ListBackups()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error listing backups: %v\n", err)
		os.Exit(1)
	}

	if len(backups) == 0 {
		fmt.Println("No backups found.")
		return
	}

	fmt.Printf("%-30s %-20s %-12s %-15s\n", "ID", "Time", "Size", "LSN Range")
	fmt.Println(string(make([]byte, 80)))
	for _, b := range backups {
		fmt.Printf("%-30s %-20s %-12d %d-%d\n",
			b.ID,
			b.StartTime.Format("2006-01-02 15:04:05"),
			b.Size,
			b.StartLSN,
			b.EndLSN,
		)
	}
}

// verifyBackup checks backup integrity.
func verifyBackup(cmd *cobra.Command, args []string) {
	cfg, err := config.LoadFile(cfgFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error loading config: %v\n", err)
		os.Exit(1)
	}

	backupCfg := &backup.Config{
		BackupDir:      cfg.Backup.BackupDir,
		ArchiveDir:     cfg.Backup.ArchiveDir,
		Compress:       cfg.Backup.Compress,
		RetentionDays:  cfg.Backup.RetentionDays,
		ArchiveCommand: cfg.Backup.ArchiveCommand,
		RestoreCommand: cfg.Backup.RestoreCommand,
	}
	mgr, err := backup.NewManager(backupCfg, cfg.Storage.DataDir, nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("Verifying backup: %s\n", args[0])
	if err := mgr.VerifyBackup(args[0]); err != nil {
		fmt.Fprintf(os.Stderr, "Verification failed: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("Backup verification successful!")
}

// runRestore restores from a backup.
func runRestore(cmd *cobra.Command, args []string, targetTime, targetLSN, archiveDir, restoreCmd string) {
	// Some cobra handlers accept cmd/args but don't need them; explicitly ignore to satisfy linters.
	_ = cmd
	_ = args
	cfg, err := config.LoadFile(cfgFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error loading config: %v\n", err)
		os.Exit(1)
	}

	backupPath := args[0]
	targetDir := args[1]

	backupCfg := &backup.Config{
		BackupDir:      cfg.Backup.BackupDir,
		ArchiveDir:     cfg.Backup.ArchiveDir,
		Compress:       cfg.Backup.Compress,
		RetentionDays:  cfg.Backup.RetentionDays,
		ArchiveCommand: cfg.Backup.ArchiveCommand,
		RestoreCommand: cfg.Backup.RestoreCommand,
	}

	opts := backup.RestoreOptions{
		BaseBackupPath: backupPath,
		TargetDir:      targetDir,
	}

	if archiveDir != "" {
		opts.ArchiveDir = archiveDir
	} else {
		opts.ArchiveDir = backupCfg.ArchiveDir
	}

	if restoreCmd != "" {
		opts.RestoreCommand = restoreCmd
	} else {
		opts.RestoreCommand = backupCfg.RestoreCommand
	}

	// Parse target time if provided
	if targetTime != "" {
		t, err := time.Parse(time.RFC3339, targetTime)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Invalid target time format (use RFC3339): %v\n", err)
			os.Exit(1)
		}
		opts.TargetTime = &t
	}

	// Parse target LSN if provided
	if targetLSN != "" {
		var lsn uint64
		if _, err := fmt.Sscanf(targetLSN, "%d", &lsn); err != nil {
			fmt.Fprintf(os.Stderr, "Invalid target LSN: %v\n", err)
			os.Exit(1)
		}
		opts.TargetLSN = &lsn
	}

	mgr, err := backup.NewManager(backupCfg, cfg.Storage.DataDir, nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("Restoring from: %s\n", backupPath)
	fmt.Printf("Target directory: %s\n", targetDir)
	if opts.TargetTime != nil {
		fmt.Printf("Target time (PITR): %s\n", opts.TargetTime.Format(time.RFC3339))
	}
	if opts.TargetLSN != nil {
		fmt.Printf("Target LSN (PITR): %d\n", *opts.TargetLSN)
	}

	result, err := mgr.Restore(opts)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Restore failed: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("\nRestore completed successfully!\n")
	fmt.Printf("  Base Backup: %s\n", result.BaseBackupID)
	fmt.Printf("  Files Restored: %d\n", result.FilesRestored)
	fmt.Printf("  WAL Segments Applied: %d\n", result.WALSegmentsApplied)
	fmt.Printf("  Restored LSN: %d\n", result.RestoredLSN)
	fmt.Printf("  Restored to:  %s\n", result.RestoredTime.Format(time.RFC3339))
	fmt.Printf("  Duration: %v\n", result.EndTime.Sub(result.StartTime))
	if result.WALSegmentsApplied > 0 {
		fmt.Println("\nArchive the restored database to a different directory (backup.archive_dir):")
		fmt.Println("its history has split off from the one archived so far.")
	}
}

// archiveWAL archives the current WAL segment.
func archiveWAL(cmd *cobra.Command, args []string) {
	cfg, err := config.LoadFile(cfgFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error loading config: %v\n", err)
		os.Exit(1)
	}

	archiveCfg := &backup.Config{
		BackupDir:      cfg.Backup.BackupDir,
		ArchiveDir:     cfg.Backup.ArchiveDir,
		Compress:       cfg.Backup.Compress,
		RetentionDays:  cfg.Backup.RetentionDays,
		ArchiveCommand: cfg.Backup.ArchiveCommand,
		RestoreCommand: cfg.Backup.RestoreCommand,
	}
	archiver, err := backup.NewArchiver(archiveCfg, cfg.Storage.DataDir, nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("Archiving WAL...")
	if err := archiver.ArchiveCurrentWAL(); err != nil {
		fmt.Fprintf(os.Stderr, "Archive failed: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("WAL archived successfully (LSN: %d)\n", archiver.LastArchivedLSN())
	if archiver.Gap() {
		fmt.Println("Warning: some records were removed from the WAL before they were archived.")
		fmt.Println("Take a new base backup: older ones cannot be rolled forward past this point.")
	}
}

// listArchivedWAL shows archived WAL segments.
func listArchivedWAL(cmd *cobra.Command, args []string) {
	cfg, err := config.LoadFile(cfgFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error loading config: %v\n", err)
		os.Exit(1)
	}

	archiveCfg := &backup.Config{
		BackupDir:      cfg.Backup.BackupDir,
		ArchiveDir:     cfg.Backup.ArchiveDir,
		Compress:       cfg.Backup.Compress,
		RetentionDays:  cfg.Backup.RetentionDays,
		ArchiveCommand: cfg.Backup.ArchiveCommand,
		RestoreCommand: cfg.Backup.RestoreCommand,
	}
	archiver, err := backup.NewArchiver(archiveCfg, "", nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}

	segments, err := archiver.ListArchivedSegments()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}

	if len(segments) == 0 {
		fmt.Println("No archived WAL segments found.")
		return
	}

	fmt.Printf("%-45s %-20s %-12s %-15s\n", "Name", "Timestamp", "Size", "LSN")
	fmt.Println(string(make([]byte, 95)))
	for _, seg := range segments {
		fmt.Printf("%-45s %-20s %-12d %d\n",
			seg.Name,
			seg.Timestamp.Format("2006-01-02 15:04:05"),
			seg.Size,
			seg.LSN,
		)
	}
}

// runPrune removes old backups and WAL archives.
func runPrune(dryRun bool, keepBackups, keepDays int) {
	cfg, err := config.LoadFile(cfgFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error loading config: %v\n", err)
		os.Exit(1)
	}

	backupCfg := &backup.Config{
		BackupDir:      cfg.Backup.BackupDir,
		ArchiveDir:     cfg.Backup.ArchiveDir,
		Compress:       cfg.Backup.Compress,
		RetentionDays:  cfg.Backup.RetentionDays,
		ArchiveCommand: cfg.Backup.ArchiveCommand,
		RestoreCommand: cfg.Backup.RestoreCommand,
	}

	mgr, err := backup.NewManager(backupCfg, cfg.Storage.DataDir, nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}

	archiver, err := backup.NewArchiver(backupCfg, "", nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}

	policy := &backup.RetentionPolicy{
		KeepBackups:       keepBackups,
		KeepDays:          keepDays,
		KeepWALForBackups: true,
		MinWALSegments:    10,
	}

	pruneCmd := &backup.PruneCommand{
		BackupMgr: mgr,
		Archiver:  archiver,
		Policy:    policy,
		DryRun:    dryRun,
	}

	result, err := pruneCmd.Execute()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Prune failed: %v\n", err)
		os.Exit(1)
	}

	if dryRun {
		fmt.Println("Dry run - no changes made")
		fmt.Println()
	}

	if len(result.BackupsToDelete) > 0 {
		fmt.Printf("Backups to delete: %d\n", len(result.BackupsToDelete))
		for _, id := range result.BackupsToDelete {
			fmt.Printf("  - %s\n", id)
		}
	} else {
		fmt.Println("No backups to delete")
	}

	if len(result.WALSegmentsToDelete) > 0 {
		fmt.Printf("WAL segments to delete: %d\n", len(result.WALSegmentsToDelete))
	} else {
		fmt.Println("No WAL segments to delete")
	}

	if result.BytesToFree > 0 {
		fmt.Printf("Space to free: %d bytes (%.2f MB)\n", result.BytesToFree, float64(result.BytesToFree)/(1024*1024))
	}

	if !dryRun {
		fmt.Printf("\nDeleted %d backups and %d WAL segments\n", result.BackupsDeleted, result.WALSegmentsDeleted)
	}
}

// runVacuum performs MVCC garbage collection on tables.
func runVacuum(table string, full bool) {
	cfg, err := config.LoadFile(cfgFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error loading config: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("Starting vacuum...")
	start := time.Now()

	if full {
		fmt.Println("Mode: FULL (aggressive compaction)")
	} else {
		fmt.Println("Mode: Standard")
	}

	fmt.Printf("Data directory: %s\n", cfg.Storage.DataDir)

	// Open through the engine so recovery restores which transactions committed.
	// Without that every transaction looks aborted, and vacuum removes live rows.
	db, err := engine.Open(engine.ConfigFrom(cfg.Storage))
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error opening database: %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = db.Close() }()

	tables, err := findTables(db.Catalog(), table)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	if len(tables) == 0 {
		fmt.Println("No tables found to vacuum.")
		return
	}

	fmt.Printf("Vacuuming %d table(s)...\n", len(tables))
	results, metrics := db.Vacuum(context.Background(), tables, full)
	for _, result := range results {
		printVacuumResult(result)
	}

	// Print summary from metrics
	fmt.Println()
	fmt.Printf("Vacuum completed in %v\n", time.Since(start))
	fmt.Printf("  Tables processed:  %d\n", metrics.VacuumRunsTotal.Load())
	fmt.Printf("  Pages scanned:     %d\n", metrics.PagesScannedTotal.Load())
	fmt.Printf("  Pages compacted:   %d\n", metrics.PagesCompactedTotal.Load())
	fmt.Printf("  Tuples removed:    %d\n", metrics.TuplesRemovedTotal.Load())
	fmt.Printf("  Bytes reclaimed:   %d\n", metrics.BytesReclaimedTotal.Load())
	if metrics.ErrorsTotal.Load() > 0 {
		fmt.Printf("  Errors:            %d\n", metrics.ErrorsTotal.Load())
	}
}

// findTables returns the tables a name given on the command line refers to: all
// tables if it is empty, one if it is qualified as database.table, and
// otherwise those of that name in any database.
func findTables(cat *catalog.Catalog, name string) ([]*catalog.TableMeta, error) {
	var found []*catalog.TableMeta
	for _, meta := range cat.AllTables() {
		if name == "" || meta.Name == name || meta.QualifiedName() == name {
			found = append(found, meta)
		}
	}
	if name != "" && len(found) == 0 {
		return nil, fmt.Errorf("table %q not found", name)
	}
	return found, nil
}

// printVacuumResult displays a single table vacuum result.
func printVacuumResult(result *vacuum.VacuumResult) {
	if result.Error != nil {
		fmt.Printf("  %-20s ERROR: %v\n", result.TableName, result.Error)
		return
	}
	fmt.Printf("  %-20s %d pages scanned, %d compacted, %d tuples removed, %d bytes reclaimed (%v)\n",
		result.TableName,
		result.PagesScanned,
		result.PagesCompacted,
		result.TuplesRemoved,
		result.BytesReclaimed,
		result.Duration(),
	)
}

// vacuumStatus shows vacuum statistics and configuration.
func vacuumStatus(cmd *cobra.Command, args []string) {
	_ = cmd
	_ = args
	cfg, err := config.LoadFile(cfgFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error loading config: %v\n", err)
		os.Exit(1)
	}

	vacuumCfg := vacuum.DefaultConfig()

	fmt.Println("Vacuum Configuration")
	fmt.Println("====================")
	fmt.Printf("Data directory: %s\n", cfg.Storage.DataDir)
	fmt.Println()

	fmt.Println("Default Thresholds:")
	fmt.Printf("  Dead tuple threshold: %d\n", vacuumCfg.DeadTupleThreshold)
	fmt.Printf("  Dead tuple ratio:     %.0f%%\n", vacuumCfg.DeadTupleRatio*100)
	fmt.Printf("  Cost limit:           %d\n", vacuumCfg.CostLimit)
	fmt.Printf("  Cost delay:           %v\n", vacuumCfg.CostDelay)
	fmt.Println()

	// Read the files directly: this works while a server has them open
	pageSize := cfg.Storage.PageSize
	if pageSize == 0 {
		pageSize = 8192
	}

	cat, err := catalog.NewCatalog(cfg.Storage.DataDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Warning: could not open catalog: %v\n", err)
		fmt.Println("Table Statistics: (unavailable)")
		return
	}
	files := make(map[string]string)
	var tables []string
	for _, meta := range cat.AllTables() {
		tables = append(tables, meta.QualifiedName())
		files[meta.QualifiedName()] = meta.StorageName()
	}
	if len(tables) == 0 {
		fmt.Println("Table Statistics: (no tables)")
		return
	}

	storageAdapter := vacuum.NewStorageAdapter(storage.NewStorage(cfg.Storage.DataDir, pageSize, nil))
	storageAdapter.Resolve = func(table string) (string, error) { return files[table], nil }
	catalogAdapter := vacuum.NewSimpleCatalogAdapter(storageAdapter, tables)

	fmt.Printf("Table Statistics (%d tables):\n", len(tables))
	fmt.Printf("  %-20s %10s %10s %10s %10s\n", "TABLE", "TOTAL", "DEAD", "RATIO", "NEEDS VAC")
	fmt.Printf("  %-20s %10s %10s %10s %10s\n", "─────", "─────", "────", "─────", "─────────")

	for _, tbl := range tables {
		stats, err := catalogAdapter.GetTableStats(tbl)
		if err != nil {
			fmt.Printf("  %-20s %10s\n", tbl, "(error)")
			continue
		}

		needsVac := "no"
		if stats.NeedsVacuum(vacuumCfg) {
			needsVac = "YES"
		}

		fmt.Printf("  %-20s %10d %10d %9.1f%% %10s\n",
			stats.TableName,
			stats.TotalTuples,
			stats.DeadTuples,
			stats.DeadRatio()*100,
			needsVac,
		)
	}

	fmt.Println()
	fmt.Println("To run vacuum:")
	fmt.Println("  veridicaldb vacuum run")
	fmt.Println("  veridicaldb vacuum run --table <name>")
	fmt.Println("  veridicaldb vacuum run --full")
}

// runTUI starts the Terminal User Interface
func runTUI(cfg *config.Config, log *log.Logger) {
	for _, message := range cfg.Unused() {
		log.Warn(message)
	}
	dbConfig := engine.ConfigFrom(cfg.Storage)
	dbConfig.Logger = log
	db, err := engine.Open(dbConfig)
	if err != nil {
		log.Error("Failed to open database", "error", err)
		fmt.Fprintf(os.Stderr, "Error: could not initialize database: %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = db.Close() }()

	session := db.NewSession()
	session.OnNotice = func(severity, message string) { fmt.Printf("%s: %s\n", severity, message) }

	coord, err := cli.SetupShardCoordinator(cfg, session)
	if err != nil {
		log.Error("Failed to initialize shard coordinator", "error", err)
		fmt.Fprintf(os.Stderr, "Error: failed to initialize sharding: %v\n", err)
		os.Exit(1)
	}
	if coord != nil {
		defer func() {
			if err := coord.Close(); err != nil {
				log.Warn("Failed to close shard coordinator", "error", err)
			}
		}()
		log.Info("Shard coordinator connected",
			"shards", len(cfg.Sharding.Nodes),
			"shard_key", cfg.Sharding.ShardKeyColumn,
		)
	}

	// Build a backup manager for the TUI's Backup screen, sharing the
	// engine's live WAL handle rather than opening a second one on the same
	// files (unlike the standalone `veridicaldb backup` commands, which run
	// as separate short-lived processes and so safely open their own).
	backupCfg := &backup.Config{
		BackupDir:      cfg.Backup.BackupDir,
		ArchiveDir:     cfg.Backup.ArchiveDir,
		Compress:       cfg.Backup.Compress,
		RetentionDays:  cfg.Backup.RetentionDays,
		ArchiveCommand: cfg.Backup.ArchiveCommand,
		RestoreCommand: cfg.Backup.RestoreCommand,
	}
	backupMgr, err := backup.NewManager(backupCfg, cfg.Storage.DataDir, db.WAL())
	if err != nil {
		log.Warn("Backup manager unavailable; the TUI's Backup screen will be disabled", "error", err)
		backupMgr = nil
	} else {
		backupMgr.SetCheckpointFunc(db.Checkpoint)
	}

	// Create TUI model
	model := tui.New(session, backupMgr)

	// Run the TUI application. A panic inside Bubble Tea's Update/View (a bug
	// in a screen) must not crash the process and leave the terminal stuck in
	// the alt-screen buffer with raw mode still enabled; recover, log it, and
	// exit with a clear message instead.
	defer func() {
		if r := recover(); r != nil {
			log.Error("TUI panic recovered", "panic", r)
			fmt.Fprintf(os.Stderr, "\nVeridicalDB TUI crashed and recovered: %v\n", r)
			os.Exit(1)
		}
	}()

	p := tea.NewProgram(model, tea.WithAltScreen())
	if _, err := p.Run(); err != nil {
		log.Error("TUI error", "error", err)
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}

	log.Info("TUI shutdown gracefully")
}

// runPgServer starts the PostgreSQL wire-protocol network server along with
// its observability endpoints (/metrics, /health, /ready, /live, pprof).
// This is the converged replacement for the former separate cmd/server
// binary, which diverged from this one (no TUI, not built by the Dockerfile
// or `make build`) and has been retired.
func runPgServer(cfg *config.Config, log *log.Logger) {
	for _, message := range cfg.Unused() {
		log.Warn(message)
	}
	dbConfig := engine.ConfigFrom(cfg.Storage)
	dbConfig.Logger = log
	db, err := engine.Open(dbConfig)
	if err != nil {
		log.Error("Failed to open database", "error", err)
		fmt.Fprintf(os.Stderr, "Error: could not initialize database: %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = db.Close() }()

	session := db.NewSession()
	session.OnNotice = func(severity, message string) { fmt.Printf("%s: %s\n", severity, message) }

	coord, err := cli.SetupShardCoordinator(cfg, session)
	if err != nil {
		log.Error("Failed to initialize shard coordinator", "error", err)
		fmt.Fprintf(os.Stderr, "Error: failed to initialize sharding: %v\n", err)
		os.Exit(1)
	}
	if coord != nil {
		defer func() {
			if err := coord.Close(); err != nil {
				log.Warn("Failed to close shard coordinator", "error", err)
			}
		}()
		log.Info("Shard coordinator connected",
			"shards", len(cfg.Sharding.Nodes),
			"shard_key", cfg.Sharding.ShardKeyColumn,
		)
	}

	sysCatalog := observability.NewSystemCatalog(db.TxnManager(), nil, db.Catalog())
	sysCatalog.SetStatistics(db.Stats())
	if coord != nil {
		sysCatalog.SetShardMetricsProvider(coord)
	}

	obsPort := cfg.Server.ObservabilityPort
	if obsPort <= 0 {
		obsPort = 8081
	}

	obsMux := http.NewServeMux()
	obsMux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = fmt.Fprint(w, sysCatalog.PrometheusMetrics())
	})
	obsMux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"status":    "healthy",
			"timestamp": time.Now().UTC().Format(time.RFC3339),
			"tables":    len(db.Catalog().AllTables()),
			"version":   build.Version,
		})
	})
	obsMux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "ready"})
	})
	obsMux.HandleFunc("/live", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "alive"})
	})
	obsMux.HandleFunc("/debug/pprof/", pprof.Index)
	obsMux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	obsMux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	obsMux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	obsMux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	obsServer := &http.Server{
		Addr:              net.JoinHostPort(cfg.Server.Host, strconv.Itoa(obsPort)),
		Handler:           obsMux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		// No write timeout: a CPU profile takes as long as it is asked to.
	}
	go func() {
		log.Info("Starting observability server", "port", obsPort)
		if err := obsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("Observability server failed", "error", err)
		}
	}()
	defer func() { _ = obsServer.Close() }()

	tlsCfg, err := cfg.PgWire.TLS.BuildTLSConfig()
	if err != nil {
		log.Error("invalid TLS configuration", "error", err)
		os.Exit(1)
	}

	pgServer := pgwire.NewServer(pgwire.ServerConfig{
		Host:           cfg.Server.Host,
		MaxConnections: cfg.Server.MaxConnections,
		ReadTimeout:    time.Duration(cfg.Server.ReadTimeoutSec) * time.Second,
		WriteTimeout:   time.Duration(cfg.Server.WriteTimeoutSec) * time.Second,

		Port:       cfg.Server.Port,
		Logger:     log,
		NewSession: db.NewSession,
		TLSConfig:  tlsCfg,

		TLSRequired: cfg.PgWire.TLS.IsRequired(),
	})
	if err := pgServer.Start(cfg.Server.Port); err != nil {
		log.Error("Failed to start pgwire server", "error", err)
		os.Exit(1)
	}
	defer func() { _ = pgServer.Stop() }()

	log.Info("PostgreSQL wire protocol server started", "host", cfg.Server.Host, "port", cfg.Server.Port)
	fmt.Printf("VeridicalDB is ready to accept connections on %s\n", net.JoinHostPort(cfg.Server.Host, strconv.Itoa(cfg.Server.Port)))
	if ip := net.ParseIP(cfg.Server.Host); ip != nil && ip.IsLoopback() {
		fmt.Println("Only this machine can connect; set server.host to 0.0.0.0 to allow others.")
	}
	fmt.Println("Connect using: psql -h localhost -p", cfg.Server.Port, "-U admin")

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan
	log.Info("Shutting down server...")
}
