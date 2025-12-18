/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.storage.relational.database;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.config.ConfigConstants;
import org.apache.gravitino.storage.relational.JDBCDatabase;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class H2Database implements JDBCDatabase {
  private static final Logger LOG = LoggerFactory.getLogger(H2Database.class);
  private String h2ConnectionUri;
  private String username;
  private String password;
  private String storagePath;
  private Thread shutdownHook;

  @Override
  public void initialize(Config config) {
    this.h2ConnectionUri = startH2Database(config);
    registerShutdownHook();
  }

  public String startH2Database(Config config) {
    String gravitinoHome = System.getenv("GRAVITINO_HOME");
    this.storagePath = getStoragePath(config);
    String originalJDBCUrl = config.get(Configs.ENTITY_RELATIONAL_JDBC_BACKEND_URL);
    this.username = config.get(Configs.ENTITY_RELATIONAL_JDBC_BACKEND_USER);
    this.password = config.get(Configs.ENTITY_RELATIONAL_JDBC_BACKEND_PASSWORD);

    String connectionUrl = constructH2URI(originalJDBCUrl, storagePath);

    try (Connection connection = DriverManager.getConnection(connectionUrl, username, password);
        Statement statement = connection.createStatement()) {
      String sqlContent =
          FileUtils.readFileToString(
              new File(
                  gravitinoHome
                      + "/scripts/h2/schema-"
                      + ConfigConstants.CURRENT_SCRIPT_VERSION
                      + "-h2.sql"),
              StandardCharsets.UTF_8);

      statement.execute(sqlContent);
    } catch (Exception e) {
      LOG.error("Failed to create table for H2 database.", e);
      throw new RuntimeException("Failed to create table for H2 database.", e);
    }

    config.set(Configs.ENTITY_RELATIONAL_JDBC_BACKEND_URL, connectionUrl);

    return connectionUrl;
  }

  private static String constructH2URI(String originURI, String storagePath) {
    if (!originURI.contains(":file:")) {
      originURI = "jdbc:h2:file:" + storagePath;
    }

    if (!originURI.contains("DB_CLOSE_DELAY")) {
      originURI = originURI + ";DB_CLOSE_DELAY=-1";
    }

    if (!originURI.contains("MODE")) {
      originURI = originURI + ";MODE=MYSQL";
    }

    if (!originURI.contains("AUTO_SERVER")) {
      originURI = originURI + ";AUTO_SERVER=TRUE";
    }

    return originURI;
  }

  private static String getStoragePath(Config config) {
    String dbPath = config.get(Configs.ENTITY_RELATIONAL_JDBC_BACKEND_PATH);
    if (StringUtils.isBlank(dbPath)) {
      return Configs.DEFAULT_RELATIONAL_JDBC_BACKEND_PATH;
    }

    Path path = Paths.get(dbPath);
    // Relative Path
    if (!path.isAbsolute()) {
      path = Paths.get(System.getenv("GRAVITINO_HOME"), dbPath);
      return path.toString();
    }

    return dbPath;
  }

  @Override
  public void close() throws IOException {
    try (Connection connection = DriverManager.getConnection(h2ConnectionUri, username, password);
        Statement statement = connection.createStatement()) {
      statement.execute("SHUTDOWN");
    } catch (Exception e) {
      LOG.error("Failed to shutdown H2 database.", e);
      throw new RuntimeException("Failed to shutdown H2 database.", e);
    } finally {
      cleanupH2Files();
      removeShutdownHook();
    }
  }

  /**
   * Register a shutdown hook to clean up H2 database files when JVM exits.
   * This ensures that temporary H2 files are cleaned up even if the application
   * exits unexpectedly or tests fail without proper cleanup.
   */
  private void registerShutdownHook() {
    shutdownHook = new Thread(() -> {
      LOG.info("Shutdown hook triggered, cleaning up H2 database files at: {}", storagePath);
      try {
        // Try to shutdown the database gracefully first
        if (h2ConnectionUri != null && username != null && password != null) {
          try (Connection connection = DriverManager.getConnection(h2ConnectionUri, username, password);
               Statement statement = connection.createStatement()) {
            statement.execute("SHUTDOWN");
            LOG.info("H2 database shutdown command executed successfully.");
          } catch (Exception e) {
            LOG.debug("Could not execute SHUTDOWN command in shutdown hook (database may already be closed): {}", e.getMessage());
          }
        }
      } finally {
        // Always attempt to clean up files
        cleanupH2Files();
      }
    }, "h2-cleanup-hook");

    Runtime.getRuntime().addShutdownHook(shutdownHook);
    LOG.debug("Registered shutdown hook for H2 database cleanup");
  }

  /**
   * Remove the shutdown hook if it was registered.
   * This is called during normal close() to prevent duplicate cleanup.
   */
  private void removeShutdownHook() {
    if (shutdownHook != null) {
      try {
        Runtime.getRuntime().removeShutdownHook(shutdownHook);
        LOG.debug("Removed shutdown hook for H2 database cleanup");
      } catch (IllegalStateException e) {
        // Shutdown already in progress, ignore
        LOG.debug("Could not remove shutdown hook (shutdown may be in progress)");
      }
      shutdownHook = null;
    }
  }

  /**
   * Clean up H2 database files from the storage path.
   * H2 creates several files with extensions: .mv.db, .trace.db, .lock.db
   */
  private void cleanupH2Files() {
    if (storagePath == null) {
      LOG.debug("Storage path is null, skipping H2 file cleanup");
      return;
    }

    try {
      File storageFile = new File(storagePath);
      File parentDir = storageFile.getParentFile();
      String baseName = storageFile.getName();

      if (parentDir != null && parentDir.exists()) {
        // H2 creates files with extensions: .mv.db, .trace.db, .lock.db, etc.
        String[] extensions = {".mv.db", ".trace.db", ".lock.db", ".h2.db"};
        for (String ext : extensions) {
          File fileToDelete = new File(parentDir, baseName + ext);
          if (fileToDelete.exists()) {
            if (fileToDelete.delete()) {
              LOG.info("Deleted H2 database file: {}", fileToDelete.getAbsolutePath());
            } else {
              LOG.warn("Failed to delete H2 database file: {}", fileToDelete.getAbsolutePath());
            }
          }
        }
      } else {
        LOG.debug("Parent directory does not exist or storage path is invalid: {}", storagePath);
      }
    } catch (Exception e) {
      LOG.warn("Error cleaning up H2 database files at {}: {}", storagePath, e.getMessage());
    }
  }
}
