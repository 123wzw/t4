package config

import (
	"fmt"
	"io/ioutil"
	"gopkg.in/yaml.v2"
)

type PostgreSQLConfig struct {
	Host                   string `yaml:"host"`
	Port                   int    `yaml:"port"`
	Database               string `yaml:"database"`
	User                   string `yaml:"user"`
	Password               string `yaml:"password"`
	SlotName               string `yaml:"slot_name"`
	PublicationName        string `yaml:"publication_name"`
	ReplicationOutputPlugin string `yaml:"replication_output_plugin"`
}

type Neo4jConfig struct {
	URI      string `yaml:"uri"`
	Username string `yaml:"username"`
	Password string `yaml:"password"`
	Database string `yaml:"database"`
}

type SyncConfig struct {
	CheckpointInterval int    `yaml:"checkpoint_interval"`
	CheckpointFile     string `yaml:"checkpoint_file"`
	BatchSize          int    `yaml:"batch_size"`
	RetryAttempts      int    `yaml:"retry_attempts"`
	RetryDelayMs       int    `yaml:"retry_delay_ms"`
}

type APIConfig struct {
	Port           int `yaml:"port"`
	DashboardPort  int `yaml:"dashboard_port"`
}

type Config struct {
	PostgreSQL PostgreSQLConfig `yaml:"postgresql"`
	Neo4j      Neo4jConfig      `yaml:"neo4j"`
	Sync       SyncConfig       `yaml:"sync"`
	API        APIConfig        `yaml:"api"`
}

func LoadConfig(configPath string) (*Config, error) {
	data, err := ioutil.ReadFile(configPath)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	var config Config
	err = yaml.Unmarshal(data, &config)
	if err != nil {
		return nil, fmt.Errorf("failed to parse config file: %w", err)
	}

	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	return &config, nil
}

func (c *Config) Validate() error {
	if c.PostgreSQL.Host == "" {
		return fmt.Errorf("postgresql.host is required")
	}
	if c.PostgreSQL.Port == 0 {
		c.PostgreSQL.Port = 5432
	}
	if c.PostgreSQL.Database == "" {
		return fmt.Errorf("postgresql.database is required")
	}
	if c.PostgreSQL.User == "" {
		return fmt.Errorf("postgresql.user is required")
	}
	if c.PostgreSQL.SlotName == "" {
		c.PostgreSQL.SlotName = "neo4j_sync_slot"
	}
	if c.PostgreSQL.PublicationName == "" {
		c.PostgreSQL.PublicationName = "neo4j_sync_publication"
	}

	if c.Neo4j.URI == "" {
		return fmt.Errorf("neo4j.uri is required")
	}

	if c.Sync.CheckpointInterval == 0 {
		c.Sync.CheckpointInterval = 1000
	}
	if c.Sync.CheckpointFile == "" {
		c.Sync.CheckpointFile = "./checkpoint.json"
	}
	if c.Sync.BatchSize == 0 {
		c.Sync.BatchSize = 100
	}
	if c.Sync.RetryAttempts == 0 {
		c.Sync.RetryAttempts = 5
	}
	if c.Sync.RetryDelayMs == 0 {
		c.Sync.RetryDelayMs = 1000
	}

	if c.API.Port == 0 {
		c.API.Port = 8080
	}
	if c.API.DashboardPort == 0 {
		c.API.DashboardPort = 3000
	}

	return nil
}

func (c *Config) GetPostgreSQLConnectionString() string {
	return fmt.Sprintf("host=%s port=%d database=%s user=%s password=%s",
		c.PostgreSQL.Host, c.PostgreSQL.Port, c.PostgreSQL.Database,
		c.PostgreSQL.User, c.PostgreSQL.Password)
}

func (c *Config) GetPostgreSQLReplicationConnectionString() string {
	return fmt.Sprintf("host=%s port=%d database=%s user=%s password=%s replication=database",
		c.PostgreSQL.Host, c.PostgreSQL.Port, c.PostgreSQL.Database,
		c.PostgreSQL.User, c.PostgreSQL.Password)
}
