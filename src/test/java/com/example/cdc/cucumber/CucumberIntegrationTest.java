package com.example.cdc.cucumber;

import io.cucumber.junit.platform.engine.Constants;
import org.junit.platform.suite.api.*;

/**
 * JUnit Platform Suite runner for all Cucumber scenarios.
 *
 * <p>Triggered by Maven Failsafe during {@code mvn verify} (the class name
 * ends in {@code IntegrationTest}, so Surefire skips it and Failsafe picks
 * it up via {@code <includes>**\/*IntegrationTest.java</includes>}).
 *
 * <h2>Allure reporting</h2>
 * {@code AllureCucumber7Jvm} is registered as a Cucumber plugin here <em>and</em>
 * in {@code junit-platform.properties} (Cucumber deduplicates by class).
 *
 * <h2>PicoContainer DI</h2>
 * Step classes declare {@link com.example.cdc.cucumber.steps.SharedContext}
 * as a constructor parameter; PicoContainer creates one instance per scenario
 * and injects it into every step class sharing the same scenario.
 */
@Suite
@IncludeEngines("cucumber")
@SelectClasspathResource("features")
@ConfigurationParameters({
        @ConfigurationParameter(
                key   = Constants.PLUGIN_PROPERTY_NAME,
                value = "pretty,io.qameta.allure.cucumber7jvm.AllureCucumber7Jvm"),
        @ConfigurationParameter(
                key   = Constants.GLUE_PROPERTY_NAME,
                value = "com.example.cdc.cucumber.steps"),
        @ConfigurationParameter(
                key   = Constants.FILTER_TAGS_PROPERTY_NAME,
                value = "not @disabled")
})
public class CucumberIntegrationTest {
    // JUnit Platform Suite — no body required
}
