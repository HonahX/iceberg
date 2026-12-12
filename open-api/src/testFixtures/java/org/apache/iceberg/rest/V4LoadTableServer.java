/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.rest;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.servlet.http.HttpServletResponseWrapper;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.eclipse.jetty.ee10.servlet.ServletContextHandler;
import org.eclipse.jetty.ee10.servlet.ServletHolder;
import org.eclipse.jetty.server.Server;

/** Serves managed V4 load responses alongside the V1 catalog operations used by engine tests. */
public class V4LoadTableServer implements AutoCloseable {
  private final JdbcCatalog catalog;
  private final Server server;
  private final List<String> requests = new CopyOnWriteArrayList<>();

  public V4LoadTableServer(Path warehouse) {
    this.catalog = new JdbcCatalog();
    catalog.setConf(new Configuration());
    catalog.initialize(
        "backend",
        Map.of(
            CatalogProperties.URI,
            "jdbc:sqlite:" + warehouse.resolve("catalog.db"),
            CatalogProperties.WAREHOUSE_LOCATION,
            warehouse.resolve("warehouse").toUri().toString(),
            "jdbc.schema-version",
            "V1"));
    this.server = new Server(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
    ServletContextHandler context = new ServletContextHandler();
    context.addServlet(new ServletHolder(new CatalogServlet()), "/*");
    server.setHandler(context);
  }

  public void start() throws Exception {
    server.start();
  }

  public String uri() {
    return server.getURI().toString();
  }

  public long count(String request) {
    return requests.stream().filter(request::equals).count();
  }

  @Override
  public void close() throws Exception {
    try {
      server.stop();
    } finally {
      catalog.close();
    }
  }

  private class CatalogServlet extends RESTCatalogServlet {
    CatalogServlet() {
      super(new RESTCatalogAdapter(catalog));
    }

    @Override
    protected void service(HttpServletRequest request, HttpServletResponse response)
        throws IOException, ServletException {
      requests.add(request.getMethod() + " " + request.getRequestURI());
      super.service(request, response);
    }

    @Override
    protected void doGet(HttpServletRequest request, HttpServletResponse response)
        throws IOException {
      String path = request.getRequestURI();
      boolean loadV2 = path.startsWith("/v2/");
      if (!loadV2 && !path.equals("/v1/config")) {
        super.doGet(request, response);
        return;
      }

      HttpServletRequest backendRequest =
          new HttpServletRequestWrapper(request) {
            @Override
            public String getRequestURI() {
              return loadV2 ? "/v1/" + path.substring("/v2/".length()) : path;
            }
          };
      StringWriter body = new StringWriter();
      HttpServletResponse backendResponse =
          new HttpServletResponseWrapper(response) {
            @Override
            public PrintWriter getWriter() throws IOException {
              return getStatus() == HttpServletResponse.SC_OK
                  ? new PrintWriter(body)
                  : super.getWriter();
            }
          };
      super.doGet(backendRequest, backendResponse);
      if (response.getStatus() != HttpServletResponse.SC_OK) {
        return;
      }

      ObjectNode json = (ObjectNode) RESTObjectMapper.mapper().readTree(body.toString());
      if (loadV2) {
        ObjectNode metadata = (ObjectNode) json.get("metadata");
        json.set("table-location", metadata.remove("location"));
        json.remove("metadata-location");
      } else {
        ArrayNode endpoints = (ArrayNode) json.get("endpoints");
        for (int pos = 0; pos < endpoints.size(); pos += 1) {
          if (endpoints.get(pos).asText().equals(Endpoint.V1_LOAD_TABLE.toString())) {
            endpoints.remove(pos);
            break;
          }
        }

        endpoints.add("GET /v2/{prefix}/namespaces/{namespace}/tables/{table}");
      }

      RESTObjectMapper.mapper().writeValue(response.getWriter(), json);
    }
  }
}
