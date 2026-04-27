#include "SqliteManager.h"

#include <chrono>
#include <ctime>
#include <iomanip>
#include <sstream>
#include <stdexcept>

namespace gateway {

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

static std::string UtcNow() {
    auto now = std::chrono::system_clock::now();
    auto tt  = std::chrono::system_clock::to_time_t(now);
    std::ostringstream oss;
    oss << std::put_time(std::gmtime(&tt), "%FT%TZ");
    return oss.str();
}

// ---------------------------------------------------------------------------
// Construction / Destruction
// ---------------------------------------------------------------------------

SqliteManager::SqliteManager(const std::string& db_path) {
    if (sqlite3_open(db_path.c_str(), &db_) != SQLITE_OK) {
        std::string err = sqlite3_errmsg(db_);
        sqlite3_close(db_);
        db_ = nullptr;
        throw std::runtime_error("[SQLite] Open failed: " + err);
    }

    // WAL mode: better concurrent read performance, safer on crash
    Exec("PRAGMA journal_mode=WAL;");

    Exec(R"(
        CREATE TABLE IF NOT EXISTS offline_data (
            id        INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT    NOT NULL,
            payload   TEXT    NOT NULL
        );
    )");
}

SqliteManager::~SqliteManager() {
    if (db_) {
        sqlite3_close(db_);
        db_ = nullptr;
    }
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

bool SqliteManager::InsertData(const std::string& payload) {
    const char* sql =
        "INSERT INTO offline_data (timestamp, payload) VALUES (?, ?);";

    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK) {
        return false;
    }

    std::string ts = UtcNow();
    sqlite3_bind_text(stmt, 1, ts.c_str(),      -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, payload.c_str(), -1, SQLITE_TRANSIENT);

    bool ok = (sqlite3_step(stmt) == SQLITE_DONE);
    sqlite3_finalize(stmt);
    return ok;
}

std::vector<OfflineRecord> SqliteManager::GetAndRemoveOldestData(int limit) {
    std::vector<OfflineRecord> records;

    // 1. SELECT the oldest `limit` rows
    const char* sel_sql =
        "SELECT id, timestamp, payload FROM offline_data "
        "ORDER BY id ASC LIMIT ?;";

    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_, sel_sql, -1, &stmt, nullptr) != SQLITE_OK) {
        return records;
    }
    sqlite3_bind_int(stmt, 1, limit);

    while (sqlite3_step(stmt) == SQLITE_ROW) {
        OfflineRecord rec;
        rec.id        = sqlite3_column_int64(stmt, 0);
        rec.timestamp = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 1));
        rec.payload   = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 2));
        records.push_back(std::move(rec));
    }
    sqlite3_finalize(stmt);

    if (records.empty()) return records;

    // 2. DELETE by id range (min..max of fetched rows — safe because ORDER BY id)
    int64_t id_min = records.front().id;
    int64_t id_max = records.back().id;

    const char* del_sql =
        "DELETE FROM offline_data WHERE id BETWEEN ? AND ?;";

    sqlite3_stmt* del_stmt = nullptr;
    if (sqlite3_prepare_v2(db_, del_sql, -1, &del_stmt, nullptr) == SQLITE_OK) {
        sqlite3_bind_int64(del_stmt, 1, id_min);
        sqlite3_bind_int64(del_stmt, 2, id_max);
        sqlite3_step(del_stmt);
        sqlite3_finalize(del_stmt);
    }

    return records;
}

// ---------------------------------------------------------------------------
// Private helpers
// ---------------------------------------------------------------------------

void SqliteManager::Exec(const char* sql) {
    char* err_msg = nullptr;
    if (sqlite3_exec(db_, sql, nullptr, nullptr, &err_msg) != SQLITE_OK) {
        std::string err(err_msg);
        sqlite3_free(err_msg);
        throw std::runtime_error(std::string("[SQLite] Exec failed: ") + err);
    }
}

} // namespace gateway
