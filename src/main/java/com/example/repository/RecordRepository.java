package com.example.repository;

import com.example.model.RecordMessage;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.List;

@Repository
public class RecordRepository {

    private final JdbcTemplate jdbcTemplate;

    public RecordRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public int[] batchInsert(List<RecordMessage> records) {
        final String sql = "INSERT INTO records (id, name, email, amount, created_at) VALUES (?, ?, ?, ?, ?) ON CONFLICT (id) DO NOTHING";
        return jdbcTemplate.batchUpdate(sql, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                RecordMessage r = records.get(i);
                ps.setObject(1, r.getId());
                ps.setString(2, r.getName());
                ps.setString(3, r.getEmail());
                ps.setBigDecimal(4, r.getAmount());
                ps.setTimestamp(5, Timestamp.from(r.getCreatedAt()));
            }

            @Override
            public int getBatchSize() {
                return records.size();
            }
        });
    }
}

