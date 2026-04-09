package com.example.cdc.unit;

import com.example.cdc.config.TableConfig;
import io.qameta.allure.Feature;
import io.qameta.allure.Story;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

@Feature("Configuration")
@DisplayName("TableConfig: вспомогательные методы конфигурации таблицы")
class TableConfigTest {

    private TableConfig tc;

    @BeforeEach
    void setUp() {
        tc = new TableConfig();
        tc.setSchema("public");
        tc.setTable("orders");
        tc.setPrimaryKey("id");
    }

    @Test
    @Story("Идентификаторы")
    @DisplayName("sourceKey() формирует строку schema.table")
    void sourceKey_formatsCorrectly() {
        assertThat(tc.sourceKey()).isEqualTo("public.orders");
    }

    @Test
    @Story("Primary key")
    @DisplayName("primaryKeyColumns() разбивает простой ключ")
    void primaryKeyColumns_splitsSingleKey() {
        assertThat(tc.primaryKeyColumns()).containsExactly("id");
    }

    @Test
    @Story("Primary key")
    @DisplayName("primaryKeyColumns() разбивает составной ключ через запятую")
    void primaryKeyColumns_splitsCompositeKey() {
        tc.setPrimaryKey("  order_id , product_id ");
        assertThat(tc.primaryKeyColumns()).containsExactly("order_id", "product_id");
    }

    @Test
    @Story("Target table resolution")
    @DisplayName("resolvedTargetTable() возвращает targetTable если задан")
    void resolvedTargetTable_usesOverrideWhenSet() {
        tc.setTargetTable("dim_orders");
        assertThat(tc.resolvedTargetTable()).isEqualTo("dim_orders");
    }

    @Test
    @Story("Target table resolution")
    @DisplayName("resolvedTargetTable() возвращает имя источника если targetTable пуст")
    void resolvedTargetTable_fallsBackToSourceTable() {
        tc.setTargetTable("");
        assertThat(tc.resolvedTargetTable()).isEqualTo("orders");
    }
}
