package com.example.cdc.unit;

import com.example.cdc.model.Operation;
import io.qameta.allure.Description;
import io.qameta.allure.Epic;
import io.qameta.allure.Feature;
import io.qameta.allure.Story;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

@Epic("CDC Model")
@Feature("Operation enum")
@DisplayName("Operation: парсинг кодов Debezium и классификация операций")
class OperationTest {

    @Test
    @Story("Парсинг корректных кодов")
    @Description("fromCode() возвращает правильный enum-элемент для каждого кода Debezium")
    @DisplayName("fromCode() корректно маппит все коды Debezium")
    void fromCode_mapsAllDebeziumCodes() {
        assertThat(Operation.fromCode("c")).isEqualTo(Operation.CREATE);
        assertThat(Operation.fromCode("u")).isEqualTo(Operation.UPDATE);
        assertThat(Operation.fromCode("d")).isEqualTo(Operation.DELETE);
        assertThat(Operation.fromCode("r")).isEqualTo(Operation.READ);
        assertThat(Operation.fromCode("t")).isEqualTo(Operation.TRUNCATE);
    }

    @ParameterizedTest(name = "код \"{0}\" должен вернуть null")
    @Story("Обработка некорректных кодов")
    @NullAndEmptySource
    @ValueSource(strings = {"x", "C", "U", " ", "create"})
    @DisplayName("fromCode() возвращает null для неизвестных кодов")
    void fromCode_returnsNullForUnknownOrNullCode(String code) {
        assertThat(Operation.fromCode(code)).isNull();
    }

    @ParameterizedTest(name = "op={0} → isUpsert={1}")
    @Story("Классификация операций")
    @CsvSource({
            "c, true",
            "u, true",
            "r, true",
            "d, false",
            "t, false"
    })
    @DisplayName("isUpsert() корректно классифицирует операции")
    void isUpsert_classifiesCorrectly(String code, boolean expected) {
        assertThat(Operation.fromCode(code).isUpsert()).isEqualTo(expected);
    }

    @Test
    @Story("Классификация операций")
    @DisplayName("isDelete() возвращает true только для DELETE")
    void isDelete_returnsTrueOnlyForDelete() {
        assertThat(Operation.DELETE.isDelete()).isTrue();
        assertThat(Operation.CREATE.isDelete()).isFalse();
        assertThat(Operation.UPDATE.isDelete()).isFalse();
        assertThat(Operation.READ.isDelete()).isFalse();
        assertThat(Operation.TRUNCATE.isDelete()).isFalse();
    }

    @Test
    @Story("Метаданные enum")
    @DisplayName("getCode() возвращает исходный Debezium-код")
    void getCode_returnsOriginalCode() {
        assertThat(Operation.CREATE.getCode()).isEqualTo("c");
        assertThat(Operation.UPDATE.getCode()).isEqualTo("u");
        assertThat(Operation.DELETE.getCode()).isEqualTo("d");
        assertThat(Operation.READ.getCode()).isEqualTo("r");
        assertThat(Operation.TRUNCATE.getCode()).isEqualTo("t");
    }
}
