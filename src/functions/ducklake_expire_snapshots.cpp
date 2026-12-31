#include "common/ducklake_util.hpp"
#include "common/ducklake_version.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry_retriever.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/common/operator/subtract.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/main/client_data.hpp"
#include "functions/ducklake_table_functions.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"

namespace duckdb {

struct ExpireSnapshotsBindData : public MetadataBindData {
	explicit ExpireSnapshotsBindData(DuckLakeCatalog &catalog) : catalog(catalog) {
	}

	DuckLakeCatalog &catalog;
	//! The criterion of the expiry
	DuckLakeSnapshotFilter filter;
	bool dry_run = false;
};

struct ExpireOlderThanOptions {
	string global_value;
	map<SchemaIndex, string> schema_values;
	map<TableIndex, string> table_values;

	bool HasScopedOverrides() const {
		return !schema_values.empty() || !table_values.empty();
	}

	bool TryResolve(SchemaIndex schema_id, TableIndex table_id, string &out) const {
		auto table_it = table_values.find(table_id);
		if (table_it != table_values.end()) {
			out = table_it->second;
			return true;
		}
		auto schema_it = schema_values.find(schema_id);
		if (schema_it != schema_values.end()) {
			out = schema_it->second;
			return true;
		}
		if (!global_value.empty()) {
			out = global_value;
			return true;
		}
		return false;
	}
};

static ExpireOlderThanOptions LoadExpireOlderThanOptions(DuckLakeMetadataManager &metadata_manager) {
	ExpireOlderThanOptions result;
	auto metadata = metadata_manager.LoadDuckLake();
	for (auto &tag : metadata.tags) {
		if (tag.key == "expire_older_than") {
			result.global_value = tag.value;
		}
	}
	for (auto &setting : metadata.schema_settings) {
		if (setting.tag.key == "expire_older_than") {
			result.schema_values[setting.schema_id] = setting.tag.value;
		}
	}
	for (auto &setting : metadata.table_settings) {
		if (setting.tag.key == "expire_older_than") {
			result.table_values[setting.table_id] = setting.tag.value;
		}
	}
	return result;
}

static timestamp_tz_t ParseOlderThanInterval(timestamp_t current_time, const string &interval_str) {
	interval_t interval;
	if (!Interval::FromString(interval_str, interval)) {
		throw InvalidInputException("Failed to parse interval: '%s'", interval_str);
	}
	auto target = SubtractOperator::Operation<timestamp_t, interval_t, timestamp_t>(current_time, interval);
	if (!Value::IsFinite(target) || Date::ExtractYear(Timestamp::GetDate(target)) < 1) {
		throw InvalidInputException("The expire_older_than option '%s' reaches back before the year 1", interval_str);
	}
	return timestamp_tz_t(target.value);
}

static vector<string> SchemaPathKeysFromInput(const string &schema_input) {
	vector<string> keys;
	keys.push_back(SQLQuotedIdentifier::ToString(schema_input));
	try {
		auto parts = QualifiedName::ParseComponents(schema_input);
		vector<string> quoted;
		quoted.reserve(parts.size());
		for (auto &part : parts) {
			quoted.push_back(SQLQuotedIdentifier::ToString(part));
		}
		auto parsed_key = StringUtil::Join(quoted, ".");
		if (!StringUtil::CIEquals(parsed_key, keys[0])) {
			keys.push_back(std::move(parsed_key));
		}
	} catch (ParserException &) {
	}
	return keys;
}

static void ResolveScopedTargetTables(ClientContext &context, DuckLakeCatalog &catalog,
                                      DuckLakeTransaction &transaction, bool has_schema, const string &schema_name,
                                      bool has_table, const string &table_name,
                                      vector<pair<TableIndex, SchemaIndex>> &targets) {
	auto &metadata_manager = transaction.GetMetadataManager();
	string effective_schema = schema_name;
	if (!has_schema) {
		auto default_schema = ClientData::Get(context).catalog_search_path->GetDefaultSchema(catalog.GetName());
		effective_schema =
		    default_schema.GetIdentifierName().empty() ? string(DEFAULT_SCHEMA) : default_schema.GetIdentifierName();
	}
	auto target_schema_keys = SchemaPathKeysFromInput(effective_schema);

	auto schema_keys = metadata_manager.LoadSchemaKeysForExpiry();
	set<SchemaIndex> matching_schema_ids;
	for (auto &entry : schema_keys) {
		for (auto &target_key : target_schema_keys) {
			if (StringUtil::CIEquals(entry.second, target_key)) {
				matching_schema_ids.insert(entry.first);
				break;
			}
		}
	}

	optional_ptr<DuckLakeSchemaEntry> live_schema;
	{
		optional_ptr<SchemaCatalogEntry> entry;
		try {
			auto parsed = QualifiedName::Parse(effective_schema);
			EntryLookupInfo schema_lookup(CatalogType::SCHEMA_ENTRY, parsed);
			entry = catalog.GetSchema(context, schema_lookup, OnEntryNotFound::RETURN_NULL);
		} catch (ParserException &) {
		}
		if (!entry) {
			EntryLookupInfo literal_lookup(CatalogType::SCHEMA_ENTRY, QualifiedName(Identifier(effective_schema)));
			entry = catalog.GetSchema(context, literal_lookup, OnEntryNotFound::RETURN_NULL);
		}
		if (entry) {
			live_schema = entry->Cast<DuckLakeSchemaEntry>();
			matching_schema_ids.insert(live_schema->GetSchemaId());
		}
	}

	auto all_tables = metadata_manager.LoadTablesForExpiry();
	set<TableIndex> added_tables;
	bool found_any = false;

	if (has_table) {
		if (live_schema) {
			EntryLookupInfo table_lookup(CatalogType::TABLE_ENTRY, QualifiedName(Identifier(table_name)));
			auto entry = live_schema->LookupEntry(catalog.GetCatalogTransaction(context), table_lookup);
			if (entry) {
				if (entry->type != CatalogType::TABLE_ENTRY) {
					throw CatalogException("\"%s\" is a %s, not a table.", table_name,
					                       CatalogTypeToString(entry->type));
				}
				found_any = true;
				auto &tbl = entry->Cast<DuckLakeTableEntry>();
				if (!DuckLakeTransaction::IsTransactionLocal(tbl.GetTableId().index) &&
				    added_tables.insert(tbl.GetTableId()).second) {
					targets.emplace_back(tbl.GetTableId(), tbl.GetSchemaId());
				}
			}
		}
		for (auto &rec : all_tables) {
			if (!matching_schema_ids.count(rec.schema_id) ||
			    !StringUtil::CIEquals(rec.table_name.GetIdentifierName(), table_name)) {
				continue;
			}
			// Include dropped tables whose final live name/schema matched, plus live committed entries
			found_any = true;
			if (added_tables.insert(rec.table_id).second) {
				targets.emplace_back(rec.table_id, rec.schema_id);
			}
		}
		if (!found_any) {
			if (matching_schema_ids.empty()) {
				throw CatalogException("Schema with name %s does not exist!", effective_schema);
			}
			throw CatalogException("Table with name %s does not exist!", table_name);
		}
	} else {
		if (matching_schema_ids.empty()) {
			throw CatalogException("Schema with name %s does not exist!", effective_schema);
		}
		for (auto &rec : all_tables) {
			if (matching_schema_ids.count(rec.schema_id) && added_tables.insert(rec.table_id).second) {
				targets.emplace_back(rec.table_id, rec.schema_id);
			}
		}
	}
}

static unique_ptr<FunctionData> DuckLakeExpireSnapshotsBind(ClientContext &context, TableFunctionBindInput &input,
                                                            vector<LogicalType> &return_types,
                                                            vector<Identifier> &names) {
	auto &ducklake_catalog = DuckLakeBaseMetadataFunction::GetCatalog(context, input);
	auto &transaction = DuckLakeTransaction::Get(context, ducklake_catalog);
	if (transaction.GetMetadataManager().IsRemote()) {
		throw NotImplementedException("DuckLake REST catalogs do not support expiring snapshots: run the maintenance "
		                              "functions on the DuckLake that the server serves");
	}
	auto result = make_uniq<ExpireSnapshotsBindData>(ducklake_catalog);
	DuckLakeSnapshotsFunction::GetSnapshotTypes(return_types, names);

	result->dry_run = DuckLakeTableFunctionUtil::GetBooleanOption(input, "dry_run", false);
	if (!result->dry_run) {
		DuckLakeTableFunctionUtil::VerifyMaintenanceWrite(context, ducklake_catalog);
	}

	bool has_schema = input.named_parameters.find(Identifier("schema")) != input.named_parameters.end();
	bool has_table = input.named_parameters.find(Identifier("table_name")) != input.named_parameters.end();
	auto schema_name = DuckLakeTableFunctionUtil::GetStringOption(input, "schema");
	auto table_name = DuckLakeTableFunctionUtil::GetStringOption(input, "table_name");
	bool is_scoped = has_schema || has_table;

	if (is_scoped && !ducklake_catalog.SupportsTableExpiry()) {
		ThrowUnsupportedByVersion(ducklake_catalog.GetDuckLakeVersion(), "per-table snapshot expiration");
	}
	if (has_schema && schema_name.empty()) {
		throw CatalogException("Schema with name \"\" does not exist!");
	}
	if (has_table && table_name.empty()) {
		throw CatalogException("Table with name \"\" does not exist!");
	}

	auto &filter = result->filter;
	auto versions_entry = input.named_parameters.find("versions");
	bool has_versions = versions_entry != input.named_parameters.end();
	if (has_versions && !versions_entry->second.IsNull()) {
		for (auto &snapshot_id : ListValue::GetChildren(versions_entry->second)) {
			if (snapshot_id.IsNull()) {
				continue;
			}
			if (BigIntValue::Get(snapshot_id) < 0) {
				throw BinderException("The versions option must only contain non-negative snapshot ids.");
			}
			filter.snapshot_ids.push_back(NumericCast<idx_t>(BigIntValue::Get(snapshot_id)));
		}
	}
	Value older_than;
	bool has_timestamp = DuckLakeTableFunctionUtil::TryGetTimestampOption(input, "older_than", older_than);
	if (has_versions && has_timestamp) {
		throw InvalidInputException(
		    "ducklake_expire_snapshots: cannot specify both 'versions' and 'older_than' parameters at the "
		    "same time. Please use only one criterion.");
	}
	if (is_scoped && has_versions) {
		throw InvalidInputException("ducklake_expire_snapshots: cannot specify 'versions' together with 'schema' or "
		                            "'table_name'. Per-table snapshot expiration only supports 'older_than' or the "
		                            "configured 'expire_older_than' option.");
	}

	if (is_scoped) {
		filter.scoped_to_tables = true;
		vector<pair<TableIndex, SchemaIndex>> resolved_tables;
		ResolveScopedTargetTables(context, ducklake_catalog, transaction, has_schema, schema_name, has_table,
		                          table_name, resolved_tables);
		if (has_timestamp) {
			auto cutoff = older_than.GetValue<timestamp_tz_t>();
			for (auto &entry : resolved_tables) {
				filter.table_targets.push_back({entry.first, cutoff});
			}
		} else {
			auto options = LoadExpireOlderThanOptions(transaction.GetMetadataManager());
			auto now = Timestamp::GetCurrentTimestamp();
			for (auto &entry : resolved_tables) {
				string interval_str;
				if (options.TryResolve(entry.second, entry.first, interval_str)) {
					filter.table_targets.push_back({entry.first, ParseOlderThanInterval(now, interval_str)});
				}
			}
		}
		if (result->dry_run) {
			for (auto &snapshot : transaction.ExpirableSnapshots(filter)) {
				result->rows.push_back(DuckLakeSnapshotsFunction::GetSnapshotValues(snapshot));
			}
		}
		return std::move(result);
	}

	if (!has_versions && !has_timestamp && ducklake_catalog.SupportsTableExpiry()) {
		auto options = LoadExpireOlderThanOptions(transaction.GetMetadataManager());
		if (options.HasScopedOverrides()) {
			auto now = Timestamp::GetCurrentTimestamp();
			auto all_tables = transaction.GetMetadataManager().LoadTablesForExpiry();
			vector<pair<TableIndex, timestamp_tz_t>> table_cutoffs;
			for (auto &rec : all_tables) {
				string interval_str;
				if (options.TryResolve(rec.schema_id, rec.table_id, interval_str)) {
					table_cutoffs.emplace_back(rec.table_id, ParseOlderThanInterval(now, interval_str));
				}
			}
			if (!options.global_value.empty()) {
				auto effective_global_cutoff = ParseOlderThanInterval(now, options.global_value);
				for (auto &entry : table_cutoffs) {
					if (entry.second < effective_global_cutoff) {
						effective_global_cutoff = entry.second;
					}
				}
				filter.exclude_latest = true;
				filter.older_than =
				    DuckLakeTableFunctionUtil::FormatTimestampISO8601(timestamp_t(effective_global_cutoff.value));
				for (auto &entry : table_cutoffs) {
					if (entry.second > effective_global_cutoff) {
						filter.table_targets.push_back({entry.first, entry.second});
					}
				}
			} else {
				filter.snapshot_ids.clear();
				filter.has_snapshot_ids = true;
				for (auto &entry : table_cutoffs) {
					filter.table_targets.push_back({entry.first, entry.second});
				}
			}
			if (result->dry_run) {
				for (auto &snapshot : transaction.ExpirableSnapshots(filter)) {
					result->rows.push_back(DuckLakeSnapshotsFunction::GetSnapshotValues(snapshot));
				}
			}
			return std::move(result);
		}
	}

	const auto older_than_default = ducklake_catalog.GetConfigOption<string>("expire_older_than", {}, "");

	// an empty version set, or no criterion and no global default, expires no snapshots
	if ((has_versions && filter.snapshot_ids.empty()) ||
	    (!has_versions && !has_timestamp && older_than_default.empty())) {
		// the expiry still drops the tags whose expiry time has passed, an empty id list selects no snapshots
		filter.snapshot_ids.clear();
		filter.has_snapshot_ids = true;
		return std::move(result);
	}

	// we can never delete the most recent snapshot
	filter.exclude_latest = true;
	if (has_timestamp) {
		auto from_timestamp = older_than.GetValue<timestamp_tz_t>();
		filter.older_than = DuckLakeTableFunctionUtil::FormatTimestampISO8601(timestamp_t(from_timestamp.value));
	} else if (!has_versions) {
		filter.older_than =
		    DuckLakeTableFunctionUtil::FormatTimestampOlderThan("expire_older_than", older_than_default);
	} else {
		filter.has_snapshot_ids = true;
	}
	if (result->dry_run) {
		for (auto &snapshot : transaction.ExpirableSnapshots(filter)) {
			result->rows.push_back(DuckLakeSnapshotsFunction::GetSnapshotValues(snapshot));
		}
	}
	return std::move(result);
}

void DuckLakeExpireSnapshotsExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->Cast<ExpireSnapshotsBindData>();
	auto &state = data_p.global_state->Cast<DuckLakeRunOnceState>();
	// the rows are the expired snapshots, or the candidates of a dry run
	if (!state.executed) {
		state.executed = true;
		if (data.dry_run) {
			state.rows = data.rows;
		} else {
			auto &transaction = DuckLakeTransaction::Get(context, data.catalog);
			for (auto &snapshot : transaction.ExpireSnapshots(data.filter)) {
				state.rows.push_back(DuckLakeSnapshotsFunction::GetSnapshotValues(snapshot));
			}
		}
	}
	if (state.offset >= state.rows.size()) {
		return;
	}
	DuckLakeBaseMetadataFunction::ScanRows(state.rows, state.offset, output);
}

DuckLakeExpireSnapshotsFunction::DuckLakeExpireSnapshotsFunction()
    : TableFunction("ducklake_expire_snapshots", FunctionSignature().AddPositionalOnly("catalog", LogicalType::VARCHAR),
                    DuckLakeExpireSnapshotsExecute, DuckLakeExpireSnapshotsBind, DuckLakeRunOnceState::Init) {
	GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options
		    .Add("older_than", LogicalType::TIMESTAMP_TZ)
		    // BIGINT rather than UBIGINT: a caller writes "versions => [2]", which is a list of signed literals, and
		    // an unsigned parameter has no implicit cast from one. The range is checked below instead.
		    .Add("versions", LogicalType::LIST(LogicalType::BIGINT))
		    .Add("dry_run", LogicalType::BOOLEAN)
		    .Add("schema", LogicalType::VARCHAR)
		    .Add("table_name", LogicalType::VARCHAR);
	});
}

} // namespace duckdb
