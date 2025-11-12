package com.example;

import org.gradle.api.*;
import org.gradle.api.tasks.testing.Test;

import java.io.File;
import java.util.*;
import java.util.stream.Collectors;

public class TestTaskConfiguratorPlugin implements Plugin<Project> {
    @Override
    public void apply(Project project) {
        project.afterEvaluate(p -> {
            Test testTask = (Test) project.getTasks().findByName("test");
            if (testTask == null) return;

            String additionalETLSuite = (String) project.findProperty("etlSuiteName");
            if (additionalETLSuite == null) additionalETLSuite = "etl";

            configureTestNG(testTask, project, additionalETLSuite);
            configureDoLast(testTask, project);
        });
    }

    private void configureTestNG(Test testTask, Project project, String additionalETLSuite) {
        testTask.useTestNG();

        testTask.doFirst(task -> {
            if (project.getGradle().getStartParameter().getTaskNames().stream()
                    .noneMatch(t -> t.toLowerCase().contains("test"))) return;

            String basePath = "src/test/resources/suites/";
            String fileExtension = ".xml";
            List<String> suiteNames = new ArrayList<>();

            String schemasNameParam = System.getProperty("schemasName");
            if (schemasNameParam == null)
                schemasNameParam = (String) project.findProperty("testSuites");

            String wfNamesParam = System.getProperty("wfNames");

            if (schemasNameParam != null && !schemasNameParam.isEmpty()) {
                suiteNames.addAll(Arrays.stream(schemasNameParam.split(",\\s*"))
                        .map(String::trim).collect(Collectors.toList()));

                if (wfNamesParam != null && !wfNamesParam.trim().isEmpty()) {
                    suiteNames.add(additionalETLSuite);
                    project.getLogger().warn("Add ETL suite");
                }
            } else if (wfNamesParam != null && !wfNamesParam.trim().isEmpty()) {
                suiteNames.add(additionalETLSuite);
                project.getLogger().warn("Add ETL suite");
            } else {
                File suitesDir = project.file(basePath);
                if (suitesDir.exists() && suitesDir.isDirectory()) {
                    suiteNames = Arrays.stream(Objects.requireNonNull(suitesDir.listFiles()))
                            .filter(f -> f.getName().endsWith(".xml"))
                            .map(f -> f.getName().replace(".xml", ""))
                            .collect(Collectors.toList());
                    project.getLogger().warn("No schemasName and wfNames provided, running all test suites from " + basePath);
                } else {
                    throw new GradleException("No schemasName provided and default suites directory not found: " + basePath);
                }
            }

            List<String> resolvedPaths = suiteNames.stream()
                    .map(it -> {
                        String fileName = it.endsWith(fileExtension) ? it : it + fileExtension;
                        File f = new File(fileName);
                        return f.isAbsolute() ? fileName : basePath + fileName;
                    })
                    .collect(Collectors.toList());

            List<String> validSuites = resolvedPaths.stream()
                    .filter(it -> new File(it).exists())
                    .collect(Collectors.toList());

            List<String> invalidSuites = resolvedPaths.stream()
                    .filter(it -> !new File(it).exists())
                    .collect(Collectors.toList());

            if (!invalidSuites.isEmpty()) {
                project.getLogger().warn("Suite files not found and will be ignored:");
                invalidSuites.forEach(it -> {
                    String name = new File(it).getName().replace(".xml", "");
                    project.getLogger().warn("- name scheme: " + name);
                });
            }

            if (!validSuites.isEmpty()) {
                testTask.setTestClassesDirs(project.files(validSuites));
            } else {
                project.getLogger().warn("Suite files not found. Test task will be skipped");
                testTask.setEnabled(false);
            }

            testTask.systemProperty("wfNames", System.getProperty("wfNames", ""));
            testTask.systemProperty("repoName", System.getProperty("repoName", ""));
            testTask.systemProperty("issueKey", System.getProperty("issueKey", ""));
            testTask.systemProperty("schemasName", System.getProperty("schemasName", ""));
        });
    }

    private void configureDoLast(Test testTask, Project project) {
        testTask.doLast(task -> {
            File allureResults = project.file("build/allure-results");
            if (allureResults.exists()) {
                File[] skipped = allureResults.listFiles(file ->
                        file.getName().endsWith(".json") &&
                        fileContains(file, "\"status\":\"skipped\""));
                if (skipped != null) {
                    for (File f : skipped) f.delete();
                    project.getLogger().warn("Delete " + skipped.length + " skipped tests from " + allureResults);
                }
            }
        });
    }

    private boolean fileContains(File f, String text) {
        try (Scanner sc = new Scanner(f)) {
            while (sc.hasNextLine())
                if (sc.nextLine().contains(text)) return true;
        } catch (Exception ignored) {}
        return false;
    }
}
