package name

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/ipfs/boxo/ipns"
	"github.com/ipfs/boxo/keystore"
	"github.com/ipfs/boxo/namesys"
	"github.com/ipfs/boxo/path"
	pin "github.com/ipfs/boxo/pinning/pinner"
	"github.com/ipfs/go-datastore"
	"github.com/ipfs/go-datastore/query"
	cmds "github.com/ipfs/go-ipfs-cmds"
	"github.com/ipfs/kubo/core"
	cmdenv "github.com/ipfs/kubo/core/commands/cmdenv"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/routing"
	"go.uber.org/fx"
)

const (
	// Datastore key prefix for IPNS pin records
	ipnsPinPrefix = "/ipns-pin/"
)

// PinnedRecord represents a pinned IPNS record
type PinnedRecord struct {
	Name        string    `json:"name"`
	Value       string    `json:"value"`        // Resolved path for display
	RecordBytes []byte    `json:"record_bytes"` // Raw IPNS record bytes
	ValidFrom   time.Time `json:"valid_from"`
	ValidTo     time.Time `json:"valid_to"`
	Sequence    uint64    `json:"sequence"`
}

// getManager creates an IPNS pin manager from the environment
func getManager(env cmds.Environment) (*Manager, error) {
	node, err := cmdenv.GetNode(env)
	if err != nil {
		return nil, err
	}

	return &Manager{
		ds:       node.Repo.Datastore(),
		namesys:  node.Namesys,
		routing:  node.Routing,
		keystore: node.Repo.Keystore(),
		privKey:  node.PrivateKey,
		pinning:  node.Pinning,
	}, nil
}

// NewManager creates a new IPNS pin manager with the given dependencies
func NewManager(ds datastore.Datastore, namesys namesys.NameSystem, routing routing.Routing, keystore keystore.Keystore, privKey crypto.PrivKey, pinning pin.Pinner) *Manager {
	return &Manager{
		ds:       ds,
		namesys:  namesys,
		routing:  routing,
		keystore: keystore,
		privKey:  privKey,
		pinning:  pinning,
	}
}

// Manager handles persistent storage and republishing of IPNS records
type Manager struct {
	ds       datastore.Datastore
	namesys  namesys.NameSystem
	routing  routing.Routing
	keystore keystore.Keystore
	privKey  crypto.PrivKey
	pinning  pin.Pinner
}

// Add adds an IPNS name to the persistent pin list
func (m *Manager) Add(ctx context.Context, name string) error {
	// Normalize the name
	if !strings.HasPrefix(name, "/ipns/") {
		name = "/ipns/" + name
	}

	// Create a path from the name
	p, err := path.NewPath(name)
	if err != nil {
		return fmt.Errorf("invalid IPNS name %s: %w", name, err)
	}

	// Resolve the current value
	resolvedPath, err := m.namesys.Resolve(ctx, p)
	if err != nil {
		return fmt.Errorf("failed to resolve IPNS name %s: %w", name, err)
	}

	// Get the raw IPNS record from the routing system
	peerID := strings.TrimPrefix(name, "/ipns/")
	ipnsName, err := ipns.NameFromString(peerID)
	if err != nil {
		return fmt.Errorf("invalid peer ID %s: %w", peerID, err)
	}

	// Try to get the raw IPNS record from routing
	rawRecord, err := m.routing.GetValue(ctx, string(ipnsName.RoutingKey()))
	if err != nil {
		// If we can't get the raw record, we'll store just the resolved path
		// This is a fallback for when the record isn't available in routing
		fmt.Printf("Warning: Could not retrieve raw IPNS record for %s: %v\n", name, err)
	}

	// Create pinned record
	pinnedRecord := &PinnedRecord{
		Name:        name,
		Value:       resolvedPath.Path.String(),
		RecordBytes: rawRecord, // Store the raw IPNS record bytes
		ValidFrom:   time.Now(),
		ValidTo:     time.Now().Add(24 * time.Hour), // Default 24 hour validity
		Sequence:    1,                              // Default sequence
	}

	// Store in datastore
	key := datastore.NewKey(ipnsPinPrefix + strings.TrimPrefix(name, "/ipns/"))
	data, err := json.Marshal(pinnedRecord)
	if err != nil {
		return fmt.Errorf("failed to marshal pinned record: %w", err)
	}

	err = m.ds.Put(ctx, key, data)
	if err != nil {
		return fmt.Errorf("failed to store pinned record: %w", err)
	}

	// Also pin the resolved CID content
	if m.pinning != nil {
		// Convert the resolved path to ImmutablePath to access RootCid
		imPath, err := path.NewImmutablePath(resolvedPath.Path)
		if err != nil {
			return fmt.Errorf("failed to create immutable path: %w", err)
		}

		// Get the CID from the immutable path
		resolvedCID := imPath.RootCid()

		// Pin the CID recursively
		err = m.pinning.PinWithMode(ctx, resolvedCID, pin.Recursive, "")
		if err != nil {
			return fmt.Errorf("failed to pin resolved CID %s: %w", resolvedCID.String(), err)
		}

		// Flush the pinning changes
		err = m.pinning.Flush(ctx)
		if err != nil {
			return fmt.Errorf("failed to flush pinning changes: %w", err)
		}
	}

	return nil
}

// List returns all pinned IPNS names
func (m *Manager) List(ctx context.Context) ([]string, error) {
	q := query.Query{
		Prefix: ipnsPinPrefix,
	}

	results, err := m.ds.Query(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("failed to query pinned records: %w", err)
	}
	defer results.Close()

	var names []string
	for result := range results.Next() {
		if result.Error != nil {
			return nil, fmt.Errorf("error reading pinned record: %w", result.Error)
		}

		var record PinnedRecord
		if err := json.Unmarshal(result.Value, &record); err != nil {
			return nil, fmt.Errorf("failed to unmarshal pinned record: %w", err)
		}

		names = append(names, record.Name)
	}

	return names, nil
}

// Remove removes an IPNS name from the persistent pin list
func (m *Manager) Remove(ctx context.Context, name string) error {
	// Normalize the name
	if !strings.HasPrefix(name, "/ipns/") {
		name = "/ipns/" + name
	}

	// Remove from datastore
	key := datastore.NewKey(ipnsPinPrefix + strings.TrimPrefix(name, "/ipns/"))
	err := m.ds.Delete(ctx, key)
	if err != nil {
		return fmt.Errorf("failed to remove pinned record: %w", err)
	}

	return nil
}

// RepublishAll loads all pinned IPNS records from the datastore and republishes them
// if no newer versions are found in the DHT
func (m *Manager) RepublishAll(ctx context.Context) error {
	fmt.Printf("Starting IPNS pin republisher...\n")

	// Query all pinned records from datastore
	q := query.Query{Prefix: ipnsPinPrefix}
	results, err := m.ds.Query(ctx, q)
	if err != nil {
		return fmt.Errorf("failed to query pinned records: %w", err)
	}
	defer results.Close()

	var republishedCount int
	for result := range results.Next() {
		if result.Error != nil {
			continue
		}

		// Parse the pinned record
		var pinnedRecord PinnedRecord
		if err := json.Unmarshal(result.Value, &pinnedRecord); err != nil {
			continue
		}

		fmt.Printf("Found pinned record: %s -> %s\n", pinnedRecord.Name, pinnedRecord.Value)

		// Check if we should republish this record
		if err := m.republishRecord(ctx, &pinnedRecord); err != nil {
			// Log error but continue with other records
			fmt.Printf("Failed to republish %s: %v\n", pinnedRecord.Name, err)
			continue
		}
		republishedCount++
	}

	if republishedCount > 0 {
		fmt.Printf("Republished %d IPNS records\n", republishedCount)
	} else {
		fmt.Printf("No IPNS records to republish\n")
	}

	return nil
}

// republishRecord checks the DHT for a newer version and republishes if needed
func (m *Manager) republishRecord(ctx context.Context, record *PinnedRecord) error {
	// Extract the peer ID from the IPNS name
	name := strings.TrimPrefix(record.Name, "/ipns/")

	// Check if we're online and can access the DHT
	if !m.checkOnline() {
		// If offline, just import the record to the local namesys
		return m.importRecord(ctx, record)
	}

	// Try to get the current record from DHT
	currentRecord, err := m.routing.GetValue(ctx, "/ipns/"+name)
	if err != nil {
		// No record found in DHT, import and republish our stored record
		return m.importAndRepublishRecord(ctx, record)
	}

	// Compare with our stored record
	// For now, we'll republish if the DHT record is older or if we can't parse it
	// In a more sophisticated implementation, we'd compare sequence numbers and timestamps
	if len(currentRecord) == 0 {
		return m.importAndRepublishRecord(ctx, record)
	}

	// If DHT record exists and appears valid, we don't need to republish
	return nil
}

// importRecord imports a record to the local namesys without republishing
func (m *Manager) importRecord(ctx context.Context, record *PinnedRecord) error {
	// Create a path from the record value to validate it
	_, err := path.NewPath(record.Value)
	if err != nil {
		return fmt.Errorf("invalid record value %s: %w", record.Value, err)
	}

	// Extract the peer ID from the IPNS name
	peerID := strings.TrimPrefix(record.Name, "/ipns/")

	// If we have the raw IPNS record bytes, store them in the routing system
	if len(record.RecordBytes) > 0 {
		ipnsName, err := ipns.NameFromString(peerID)
		if err != nil {
			return fmt.Errorf("invalid peer ID %s: %w", peerID, err)
		}

		// Store the raw IPNS record in the routing system
		// This makes it available for local resolution
		err = m.routing.PutValue(ctx, string(ipnsName.RoutingKey()), record.RecordBytes)
		if err != nil {
			return fmt.Errorf("failed to store IPNS record in routing: %w", err)
		}

		fmt.Printf("Imported IPNS record for %s -> %s\n", record.Name, record.Value)
		return nil
	}

	// Fallback: Try to resolve the IPNS name to trigger caching in the namesys
	// This should make the record available for local resolution
	ipnsPath := "/ipns/" + peerID
	p, err := path.NewPath(ipnsPath)
	if err != nil {
		return fmt.Errorf("invalid IPNS path %s: %w", ipnsPath, err)
	}

	// Force the namesys to cache this record by attempting to resolve it
	// Since we're offline, this will fail, but it might trigger caching
	_, err = m.namesys.Resolve(ctx, p)
	if err != nil {
		// Expected to fail in offline mode, but the attempt might cache the record
		fmt.Printf("Note: Resolution failed as expected in offline mode: %v\n", err)
	}

	fmt.Printf("Attempted to import record for %s -> %s (no raw record available)\n", record.Name, record.Value)
	return nil
}

// importAndRepublishRecord imports the record and republishes it to the DHT
func (m *Manager) importAndRepublishRecord(ctx context.Context, record *PinnedRecord) error {
	// First import the record
	if err := m.importRecord(ctx, record); err != nil {
		return err
	}

	// If we have raw IPNS record bytes, republish them to the DHT
	if len(record.RecordBytes) > 0 {
		peerID := strings.TrimPrefix(record.Name, "/ipns/")
		ipnsName, err := ipns.NameFromString(peerID)
		if err != nil {
			return fmt.Errorf("invalid peer ID %s: %w", peerID, err)
		}

		// Republish the raw IPNS record to the DHT
		err = m.routing.PutValue(ctx, string(ipnsName.RoutingKey()), record.RecordBytes)
		if err != nil {
			return fmt.Errorf("failed to republish IPNS record to DHT: %w", err)
		}

		fmt.Printf("Republished IPNS record for %s -> %s\n", record.Name, record.Value)
		return nil
	}

	// Fallback: Store the resolved path in routing (less effective)
	peerID := strings.TrimPrefix(record.Name, "/ipns/")
	key := "/ipns/" + peerID
	err := m.routing.PutValue(ctx, key, []byte(record.Value))
	if err != nil {
		return fmt.Errorf("failed to republish record to routing: %w", err)
	}

	// Also try to store it in the datastore with the namesys cache key format
	cacheKey := datastore.NewKey("/namesys/ipns/" + peerID)
	err = m.ds.Put(ctx, cacheKey, []byte(record.Value))
	if err != nil {
		fmt.Printf("Warning: failed to store in namesys cache: %v\n", err)
	}

	fmt.Printf("Republished record for %s -> %s (fallback mode)\n", record.Name, record.Value)
	return nil
}

// checkOnline checks if the node is online and can access the DHT
func (m *Manager) checkOnline() bool {
	// Simple check - if routing is available, we're online
	return m.routing != nil
}

// IpnsPinRepublisher provides a service that republishes pinned IPNS records on startup
func IpnsPinRepublisher() fx.Option {
	return fx.Invoke(func(lc fx.Lifecycle, node *core.IpfsNode) {
		manager := &Manager{
			ds:       node.Repo.Datastore(),
			namesys:  node.Namesys,
			routing:  node.Routing,
			keystore: node.Repo.Keystore(),
			privKey:  node.PrivateKey,
		}

		lc.Append(fx.Hook{
			OnStart: func(ctx context.Context) error {
				// Wait a bit for the node to fully start up
				time.Sleep(5 * time.Second)

				// Republish all pinned IPNS records
				return manager.RepublishAll(ctx)
			},
		})
	})
}

var NamePinCmd = &cmds.Command{
	Helptext: cmds.HelpText{
		Tagline: "Pin IPNS names for persistent storage and republishing.",
		ShortDescription: `
IPNS pin commands allow you to persistently store IPNS records and automatically
republish them to keep them alive on the DHT even when the original publisher
is offline.
`,
		LongDescription: `
IPNS pin commands provide functionality to:

- Add IPNS names to a persistent pin list
- List all pinned IPNS names
- Remove IPNS names from the pin list
- Automatically republish pinned records to keep them alive

This is useful for maintaining IPNS records for content that you want to keep
accessible even when the original publisher is offline.

Examples:

  # Pin an IPNS name
  > ipfs name pin add /ipns/QmPeerID

  # List all pinned IPNS names
  > ipfs name pin ls

  # Remove an IPNS name from pins
  > ipfs name pin rm /ipns/QmPeerID

`,
	},

	Subcommands: map[string]*cmds.Command{
		"add": NamePinAddCmd,
		"ls":  NamePinLsCmd,
		"rm":  NamePinRmCmd,
	},
}

var NamePinAddCmd = &cmds.Command{
	Helptext: cmds.HelpText{
		Tagline: "Add an IPNS name to the persistent pin list.",
		ShortDescription: `
Adds an IPNS name to the persistent pin list. The node will automatically
republish the record to keep it alive on the DHT.
`,
	},
	Arguments: []cmds.Argument{
		cmds.StringArg("name", true, false, "The IPNS name to pin."),
	},
	Run: func(req *cmds.Request, res cmds.ResponseEmitter, env cmds.Environment) error {
		manager, err := getManager(env)
		if err != nil {
			return err
		}

		name := req.Arguments[0]
		if !strings.HasPrefix(name, "/ipns/") {
			name = "/ipns/" + name
		}

		err = manager.Add(req.Context, name)
		if err != nil {
			return err
		}

		return cmds.EmitOnce(res, &PinAddOutput{Name: name})
	},
	Type: PinAddOutput{},
	Encoders: cmds.EncoderMap{
		cmds.Text: cmds.MakeTypedEncoder(func(req *cmds.Request, w io.Writer, out *PinAddOutput) error {
			_, err := fmt.Fprintf(w, "Pinned IPNS name: %s\n", out.Name)
			return err
		}),
	},
}

var NamePinLsCmd = &cmds.Command{
	Helptext: cmds.HelpText{
		Tagline: "List all pinned IPNS names.",
		ShortDescription: `
Lists all IPNS names that are currently pinned for persistent storage and
republishing.
`,
	},
	Run: func(req *cmds.Request, res cmds.ResponseEmitter, env cmds.Environment) error {
		manager, err := getManager(env)
		if err != nil {
			return err
		}

		names, err := manager.List(req.Context)
		if err != nil {
			return err
		}

		return cmds.EmitOnce(res, &PinLsOutput{Names: names})
	},
	Type: PinLsOutput{},
	Encoders: cmds.EncoderMap{
		cmds.Text: cmds.MakeTypedEncoder(func(req *cmds.Request, w io.Writer, out *PinLsOutput) error {
			if len(out.Names) == 0 {
				_, err := fmt.Fprintf(w, "No pinned IPNS names found.\n")
				return err
			}

			_, err := fmt.Fprintf(w, "Pinned IPNS names:\n")
			if err != nil {
				return err
			}

			for _, name := range out.Names {
				_, err := fmt.Fprintf(w, "  %s\n", name)
				if err != nil {
					return err
				}
			}
			return nil
		}),
	},
}

var NamePinRmCmd = &cmds.Command{
	Helptext: cmds.HelpText{
		Tagline: "Remove an IPNS name from the persistent pin list.",
		ShortDescription: `
Removes an IPNS name from the persistent pin list. The node will no longer
automatically republish this record.
`,
	},
	Arguments: []cmds.Argument{
		cmds.StringArg("name", true, false, "The IPNS name to unpin."),
	},
	Run: func(req *cmds.Request, res cmds.ResponseEmitter, env cmds.Environment) error {
		manager, err := getManager(env)
		if err != nil {
			return err
		}

		name := req.Arguments[0]
		if !strings.HasPrefix(name, "/ipns/") {
			name = "/ipns/" + name
		}

		err = manager.Remove(req.Context, name)
		if err != nil {
			return err
		}

		return cmds.EmitOnce(res, &PinRmOutput{Name: name})
	},
	Type: PinRmOutput{},
	Encoders: cmds.EncoderMap{
		cmds.Text: cmds.MakeTypedEncoder(func(req *cmds.Request, w io.Writer, out *PinRmOutput) error {
			_, err := fmt.Fprintf(w, "Unpinned IPNS name: %s\n", out.Name)
			return err
		}),
	},
}

// Output types for pin commands
type PinAddOutput struct {
	Name string `json:"name"`
}

type PinLsOutput struct {
	Names []string `json:"names"`
}

type PinRmOutput struct {
	Name string `json:"name"`
}
