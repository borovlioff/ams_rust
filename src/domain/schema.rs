use serde::{Deserialize, Serialize};
use std::collections::HashMap;

pub type SchemaVersion = u32;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaConfig {
    pub name: String,
    #[serde(default)]
    pub entity_type: EntityType,
    pub current_version: SchemaVersion,
    pub versions: Vec<SchemaVersionDef>,
    #[serde(default)]
    pub indexes: Vec<IndexDefinition>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum EntityType {
    #[default]
    Default,
    Temporal,
    Hierarchical,
    Versioned,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaVersionDef {
    pub version: SchemaVersion,
    pub fields: HashMap<String, FieldDefinition>,
    pub migration_from: Option<SchemaVersion>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FieldDefinition {
    #[serde(rename = "type")]
    pub r#type: FieldType,
    pub required: bool,
    #[serde(default)]
    pub unique: bool,
    #[serde(default)]
    pub indexed: bool,
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub pattern: Option<String>,
    #[serde(default)]
    pub default: Option<serde_json::Value>,
    #[serde(default)]
    pub reference: Option<EntityReference>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldType {
    // Character types
    CharacterVarying(Option<u32>),
    Character(Option<u32>),
    Text,
    
    // Numeric types
    SmallInteger,
    Integer,
    BigInteger,
    Decimal { precision: u32, scale: u32 },
    Numeric { precision: u32, scale: u32 },
    Real,
    DoublePrecision,
    SmallSerial,
    Serial,
    BigSerial,
    
    // Boolean
    Boolean,
    
    // Date/Time types
    Date,
    Time { with_time_zone: bool },
    Timestamp { with_time_zone: bool },
    Interval,
    
    // UUID
    Uuid,
    
    // JSON types
    Json,
    Jsonb,
    
    // Array types
    Array { element_type: Box<FieldType>, dimensions: Option<u32> },
    
    // Composite types
    Composite,
    
    // Network address types
    Inet,
    Cidr,
    MacAddr,
    MacAddr8,
    
    // Bit string types
    Bit { length: Option<u32>, varying: bool },
    
    // Text search types
    TsVector,
    TsQuery,
    
    // Geometric types
    Point,
    Line,
    Lseg,
    Box,
    Path,
    Polygon,
    Circle,
    
    // Monetary types
    Money,
    
    // Binary data
    ByteA,
    
    // XML
    Xml,
    
    // Range types
    Int4Range,
    Int8Range,
    NumRange,
    TsRange,
    TstzRange,
    DateRange,
    
    // Other
    Unknown,
}

impl Default for FieldType {
    fn default() -> Self {
        FieldType::Text
    }
}

impl FieldType {
    pub fn to_sql_type(&self) -> String {
        match self {
            FieldType::CharacterVarying(Some(n)) => format!("CHARACTER VARYING({})", n),
            FieldType::CharacterVarying(None) => "CHARACTER VARYING".to_string(),
            FieldType::Character(Some(n)) => format!("CHARACTER({})", n),
            FieldType::Character(None) => "CHARACTER".to_string(),
            FieldType::Text => "TEXT".to_string(),
            
            FieldType::SmallInteger => "SMALLINT".to_string(),
            FieldType::Integer => "INTEGER".to_string(),
            FieldType::BigInteger => "BIGINT".to_string(),
            FieldType::Decimal { precision, scale } => format!("DECIMAL({}, {})", precision, scale),
            FieldType::Numeric { precision, scale } => format!("NUMERIC({}, {})", precision, scale),
            FieldType::Real => "REAL".to_string(),
            FieldType::DoublePrecision => "DOUBLE PRECISION".to_string(),
            FieldType::SmallSerial => "SMALLSERIAL".to_string(),
            FieldType::Serial => "SERIAL".to_string(),
            FieldType::BigSerial => "BIGSERIAL".to_string(),
            
            FieldType::Boolean => "BOOLEAN".to_string(),
            
            FieldType::Date => "DATE".to_string(),
            FieldType::Time { with_time_zone: true } => "TIME WITH TIME ZONE".to_string(),
            FieldType::Time { with_time_zone: false } => "TIME WITHOUT TIME ZONE".to_string(),
            FieldType::Timestamp { with_time_zone: true } => "TIMESTAMP WITH TIME ZONE".to_string(),
            FieldType::Timestamp { with_time_zone: false } => "TIMESTAMP WITHOUT TIME ZONE".to_string(),
            FieldType::Interval => "INTERVAL".to_string(),
            
            FieldType::Uuid => "UUID".to_string(),
            
            FieldType::Json => "JSON".to_string(),
            FieldType::Jsonb => "JSONB".to_string(),
            
            FieldType::Array { element_type, dimensions } => {
                let base_type = element_type.to_sql_type();
                if let Some(dims) = dimensions {
                    let brackets: String = (0..*dims).map(|_| "[]").collect();
                    format!("{}{}", base_type, brackets)
                } else {
                    format!("{}[]", base_type)
                }
            }
            
            FieldType::Composite => "RECORD".to_string(),
            
            FieldType::Inet => "INET".to_string(),
            FieldType::Cidr => "CIDR".to_string(),
            FieldType::MacAddr => "MACADDR".to_string(),
            FieldType::MacAddr8 => "MACADDR8".to_string(),
            
            FieldType::Bit { length: Some(n), varying: false } => format!("BIT({})", n),
            FieldType::Bit { length: None, varying: false } => "BIT".to_string(),
            FieldType::Bit { length: Some(n), varying: true } => format!("BIT VARYING({})", n),
            FieldType::Bit { length: None, varying: true } => "BIT VARYING".to_string(),
            
            FieldType::TsVector => "TSVECTOR".to_string(),
            FieldType::TsQuery => "TSQUERY".to_string(),
            
            FieldType::Point => "POINT".to_string(),
            FieldType::Line => "LINE".to_string(),
            FieldType::Lseg => "LSEG".to_string(),
            FieldType::Box => "BOX".to_string(),
            FieldType::Path => "PATH".to_string(),
            FieldType::Polygon => "POLYGON".to_string(),
            FieldType::Circle => "CIRCLE".to_string(),
            
            FieldType::Money => "MONEY".to_string(),
            
            FieldType::ByteA => "BYTEA".to_string(),
            
            FieldType::Xml => "XML".to_string(),
            
            FieldType::Int4Range => "INT4RANGE".to_string(),
            FieldType::Int8Range => "INT8RANGE".to_string(),
            FieldType::NumRange => "NUMRANGE".to_string(),
            FieldType::TsRange => "TSRANGE".to_string(),
            FieldType::TstzRange => "TSTZRANGE".to_string(),
            FieldType::DateRange => "DATERANGE".to_string(),
            
            FieldType::Unknown => "UNKNOWN".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EntityReference {
    pub schema: String,
    pub field: String,
    pub on_delete: Option<ReferenceAction>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReferenceAction {
    Cascade,
    SetNull,
    Restrict,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexDefinition {
    pub name: String,
    pub fields: Vec<IndexField>,
    #[serde(default)]
    pub unique: bool,
    #[serde(default)]
    pub r#type: IndexType,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexField {
    pub name: String,
    #[serde(default)]
    pub order: IndexOrder,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum IndexOrder {
    #[default]
    Asc,
    Desc,
    NullsFirst,
    NullsLast,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum IndexType {
    #[default]
    BTree,
    Hash,
    Gin,
    Gist,
    SpGist,
    Brin,
}

impl IndexType {
    pub fn to_postgres(&self) -> &'static str {
        match self {
            IndexType::BTree => "btree",
            IndexType::Hash => "hash",
            IndexType::Gin => "gin",
            IndexType::Gist => "gist",
            IndexType::SpGist => "spgist",
            IndexType::Brin => "brin",
        }
    }
}

pub trait SchemaMigrator: Send + Sync {
    fn migrate(&self, from: SchemaVersion, to: SchemaVersion, data: serde_json::Value) -> anyhow::Result<serde_json::Value>;
    fn current_version(&self) -> SchemaVersion;
    fn get_index_definitions(&self) -> Vec<IndexDefinition>;
}

pub struct ConfigSchemaMigrator {
    config: SchemaConfig,
}

impl ConfigSchemaMigrator {
    pub fn new(config: SchemaConfig) -> Self {
        Self { config }
    }
    
    pub fn get_config(&self) -> &SchemaConfig {
        &self.config
    }
}

impl SchemaMigrator for ConfigSchemaMigrator {
    fn migrate(&self, _from: SchemaVersion, _to: SchemaVersion, data: serde_json::Value) -> anyhow::Result<serde_json::Value> {
        Ok(data)
    }
    
    fn current_version(&self) -> SchemaVersion {
        self.config.current_version
    }
    
    fn get_index_definitions(&self) -> Vec<IndexDefinition> {
        self.config.indexes.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_schema_migrator_current_version() {
        let config = SchemaConfig {
            name: "test".into(),
            entity_type: EntityType::Default,
            current_version: 3,
            versions: vec![],
            indexes: vec![],
        };
        let migrator = ConfigSchemaMigrator::new(config);
        assert_eq!(migrator.current_version(), 3);
    }

    #[test]
    fn test_character_types() {
        assert_eq!(FieldType::Text.to_sql_type(), "TEXT");
        assert_eq!(FieldType::CharacterVarying(Some(100)).to_sql_type(), "CHARACTER VARYING(100)");
        assert_eq!(FieldType::CharacterVarying(None).to_sql_type(), "CHARACTER VARYING");
        assert_eq!(FieldType::Character(Some(10)).to_sql_type(), "CHARACTER(10)");
    }
    
    #[test]
    fn test_numeric_types() {
        assert_eq!(FieldType::SmallInteger.to_sql_type(), "SMALLINT");
        assert_eq!(FieldType::Integer.to_sql_type(), "INTEGER");
        assert_eq!(FieldType::BigInteger.to_sql_type(), "BIGINT");
        assert_eq!(FieldType::Decimal { precision: 10, scale: 2 }.to_sql_type(), "DECIMAL(10, 2)");
        assert_eq!(FieldType::Numeric { precision: 12, scale: 4 }.to_sql_type(), "NUMERIC(12, 4)");
        assert_eq!(FieldType::Real.to_sql_type(), "REAL");
        assert_eq!(FieldType::DoublePrecision.to_sql_type(), "DOUBLE PRECISION");
        assert_eq!(FieldType::SmallSerial.to_sql_type(), "SMALLSERIAL");
        assert_eq!(FieldType::Serial.to_sql_type(), "SERIAL");
        assert_eq!(FieldType::BigSerial.to_sql_type(), "BIGSERIAL");
    }
    
    #[test]
    fn test_datetime_types() {
        assert_eq!(FieldType::Date.to_sql_type(), "DATE");
        assert_eq!(FieldType::Time { with_time_zone: false }.to_sql_type(), "TIME WITHOUT TIME ZONE");
        assert_eq!(FieldType::Time { with_time_zone: true }.to_sql_type(), "TIME WITH TIME ZONE");
        assert_eq!(FieldType::Timestamp { with_time_zone: false }.to_sql_type(), "TIMESTAMP WITHOUT TIME ZONE");
        assert_eq!(FieldType::Timestamp { with_time_zone: true }.to_sql_type(), "TIMESTAMP WITH TIME ZONE");
        assert_eq!(FieldType::Interval.to_sql_type(), "INTERVAL");
    }
    
    #[test]
    fn test_json_types() {
        assert_eq!(FieldType::Json.to_sql_type(), "JSON");
        assert_eq!(FieldType::Jsonb.to_sql_type(), "JSONB");
    }
    
    #[test]
    fn test_array_types() {
        let arr = FieldType::Array { 
            element_type: Box::new(FieldType::Integer), 
            dimensions: None 
        };
        assert_eq!(arr.to_sql_type(), "INTEGER[]");
        
        let arr_multi = FieldType::Array { 
            element_type: Box::new(FieldType::Text), 
            dimensions: Some(2) 
        };
        assert_eq!(arr_multi.to_sql_type(), "TEXT[][]");
    }
    
    #[test]
    fn test_network_types() {
        assert_eq!(FieldType::Inet.to_sql_type(), "INET");
        assert_eq!(FieldType::Cidr.to_sql_type(), "CIDR");
        assert_eq!(FieldType::MacAddr.to_sql_type(), "MACADDR");
        assert_eq!(FieldType::MacAddr8.to_sql_type(), "MACADDR8");
    }
    
    #[test]
    fn test_bit_types() {
        assert_eq!(FieldType::Bit { length: Some(8), varying: false }.to_sql_type(), "BIT(8)");
        assert_eq!(FieldType::Bit { length: None, varying: false }.to_sql_type(), "BIT");
        assert_eq!(FieldType::Bit { length: Some(16), varying: true }.to_sql_type(), "BIT VARYING(16)");
        assert_eq!(FieldType::Bit { length: None, varying: true }.to_sql_type(), "BIT VARYING");
    }
    
    #[test]
    fn test_geometric_types() {
        assert_eq!(FieldType::Point.to_sql_type(), "POINT");
        assert_eq!(FieldType::Line.to_sql_type(), "LINE");
        assert_eq!(FieldType::Lseg.to_sql_type(), "LSEG");
        assert_eq!(FieldType::Box.to_sql_type(), "BOX");
        assert_eq!(FieldType::Path.to_sql_type(), "PATH");
        assert_eq!(FieldType::Polygon.to_sql_type(), "POLYGON");
        assert_eq!(FieldType::Circle.to_sql_type(), "CIRCLE");
    }
    
    #[test]
    fn test_range_types() {
        assert_eq!(FieldType::Int4Range.to_sql_type(), "INT4RANGE");
        assert_eq!(FieldType::Int8Range.to_sql_type(), "INT8RANGE");
        assert_eq!(FieldType::NumRange.to_sql_type(), "NUMRANGE");
        assert_eq!(FieldType::TsRange.to_sql_type(), "TSRANGE");
        assert_eq!(FieldType::TstzRange.to_sql_type(), "TSTZRANGE");
        assert_eq!(FieldType::DateRange.to_sql_type(), "DATERANGE");
    }
    
    #[test]
    fn test_index_type_to_postgres() {
        assert_eq!(IndexType::BTree.to_postgres(), "btree");
        assert_eq!(IndexType::Hash.to_postgres(), "hash");
        assert_eq!(IndexType::Gin.to_postgres(), "gin");
        assert_eq!(IndexType::Gist.to_postgres(), "gist");
        assert_eq!(IndexType::SpGist.to_postgres(), "spgist");
        assert_eq!(IndexType::Brin.to_postgres(), "brin");
    }
}
