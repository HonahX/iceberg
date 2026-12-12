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
(() => {
  const engine = document.querySelector("#engine");
  const links = document.querySelectorAll("a[data-engine]");
  const buttons = document.querySelectorAll("[data-path]");
  const flow = document.querySelector(".explorer .flow");
  const initial = flow.cloneNode(true);
  const query = document.querySelector("#query code");
  const outcome = document.querySelector("#outcome");
  const update = mode =>
    "ALTER TABLE local.db.orders SET TBLPROPERTIES ('write.update.mode' = '" + mode + "');\n" +
    "UPDATE local.db.orders SET state = 'shipped' WHERE id = 2;";
  const plan = ["plan", "Driver", "SparkScanBuilder", "Find affected rows"];
  const publish = ["publish", "Catalog", "doCommit", "Publish the snapshot"];
  const paths = {
    select: { sql: query.textContent, result: outcome.textContent },
    insert: {
      sql: "INSERT INTO local.db.orders VALUES (1, 'paid'), (2, 'pending');",
      steps: [
        ["tasks", "Executors", "TaskCommit", "Return file metadata"],
        ["append", "Driver", "MergeAppend", "Add the new files"],
        ["root", "Iceberg Core", "RootManifestProducer", "Write the root"],
        publish,
      ],
      result: "The catalog publishes the first snapshot. A new scan can now find order 2.",
    },
    cow: {
      sql: update("copy-on-write"),
      steps: [
        plan,
        ["cow", "Executors", "SparkWrite", "Rewrite affected files"],
        ["root", "Iceberg Core", "OverwriteFiles", "Replace file entries"],
        publish,
      ],
      result: "Copy-on-write replaces the file that held the pending order. A new scan sees the shipped row in its replacement.",
    },
    mor: {
      sql: update("merge-on-read"),
      steps: [
        plan,
        ["mor", "Executors", "SparkPositionDeltaWrite", "Write data and deletes"],
        ["root", "Iceberg Core", "RowDelta", "Attach the new vector"],
        publish,
      ],
      result: "Merge-on-read keeps the file. A deletion vector hides the pending row, and a new file contains the shipped row.",
    },
  };

  function showQuery(key) {
    const path = paths[key];
    buttons.forEach(button => button.setAttribute("aria-pressed", button.dataset.path === key));
    query.textContent = path.sql;
    outcome.textContent = path.result;
    const next = initial.cloneNode(true);
    path.steps?.forEach(([id, owner, method, action], i) => {
      const link = next.children[i].querySelector("a");
      link.href = "#" + id;
      link.querySelector("small").textContent = "0" + (i + 1) + " / " + owner;
      link.querySelector("b").textContent = method;
      link.lastChild.textContent = action;
    });
    flow.replaceChildren(...next.children);
  }

  function showVersion() {
    const note = document.querySelector("#version-note");
    note.textContent = engine.value === "3.5"
      ? "Spark 3.5 · Scala 2.12 · The extension rewrites UPDATE and MERGE to preserve row IDs."
      : "Spark 4.0 · Scala 2.13 · The delta writer receives row metadata from Spark.";
    note.hidden = false;
    links.forEach(link => {
      link.hidden = link.dataset.engine !== engine.value;
    });
  }

  buttons.forEach(button => button.addEventListener("click", () => showQuery(button.dataset.path)));
  engine.addEventListener("change", showVersion);
  showVersion();
  document.querySelector(".switches").hidden = false;
  engine.parentElement.hidden = false;
})();
