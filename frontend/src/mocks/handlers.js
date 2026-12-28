import { http, HttpResponse } from "msw";

const mockPartition = (eventTsHour, eventName) => [
  {
    name: "event_ts_hour",
    value: eventTsHour,
    formatted_value: `${new Date(eventTsHour * 3600000).toISOString().slice(0, 13).replace("T", " ")}:00 UTC`,
  },
  {
    name: "event_name",
    value: eventName,
    formatted_value: eventName,
  },
];

const dataWriteMetadata = {
  type: "metadata",
  virtual_read: false,
  file_path: "/warehouse/default/events/metadata/v10.metadata.json",
  node_id: "/warehouse/default/events/metadata/v10.metadata.json",
  timestamp: "2026-06-12 10:32:28.782000",
  snapshot_id: "3004708926140182071",
  previous_file: "/warehouse/default/events/metadata/v9.metadata.json",
  last_sequence_number: 6,
  format_version: 2,
  partition_spec_id: 0,
  current_schema_id: 2,
  sort_order_id: 0,
  refs: {
    main: { "snapshot-id": "3004708926140182071", type: "branch" },
    my_test_branch: {
      "snapshot-id": "7633604781669548673",
      type: "branch",
    },
  },
  properties: {
    owner: "root",
    "write.delete.mode": "merge-on-read",
    "write.merge.mode": "merge-on-read",
    "write.parquet.compression-codec": "zstd",
    "write.update.mode": "merge-on-read",
  },
  pointed_snapshots_files: [
    {
      "snapshot-id": "3200045318442131660",
      "manifest-list":
        "/warehouse/default/events/metadata/snap-3200045318442131660-1-8768a6db-e17b-48e0-a758-2b97ea7170ac.avro",
    },
    {
      "snapshot-id": "2170216877480741855",
      "manifest-list":
        "/warehouse/default/events/metadata/snap-2170216877480741855-1-ac0556ac-ac96-42b2-97b5-3f976af9f5c6.avro",
    },
    {
      "snapshot-id": "3037121856853733940",
      "manifest-list":
        "/warehouse/default/events/metadata/snap-3037121856853733940-1-ff9b67d2-2f67-42fe-9e15-de3e66f5d8fa.avro",
    },
    {
      "snapshot-id": "3978455952979011601",
      "manifest-list":
        "/warehouse/default/events/metadata/snap-3978455952979011601-1-38b43092-153e-45d9-b43d-879203cd1549.avro",
    },
    {
      "snapshot-id": "7633604781669548673",
      "manifest-list":
        "/warehouse/default/events/metadata/snap-7633604781669548673-1-39ba9de2-9487-4364-8143-9ed7ad46feb9.avro",
    },
    {
      "snapshot-id": "3004708926140182071",
      "manifest-list":
        "/warehouse/default/events/metadata/snap-3004708926140182071-1-b67343c2-fa63-4819-a10e-56c39993e302.avro",
    },
  ],
  pointed_table_statistics_files: [],
  pointed_partition_statistics_files: [],
  pointed_metadata_log_count: 9,
  child_files: [
    "/warehouse/default/events/metadata/snap-3004708926140182071-1-b67343c2-fa63-4819-a10e-56c39993e302.avro",
    "/warehouse/default/events/metadata/snap-7633604781669548673-1-39ba9de2-9487-4364-8143-9ed7ad46feb9.avro",
  ],
};

const tableStatisticsMetadata = {
  ...dataWriteMetadata,
  file_path: "/warehouse/default/events/metadata/v11.metadata.json",
  node_id: "/warehouse/default/events/metadata/v11.metadata.json",
  timestamp: "2026-06-12 10:32:29.782000",
  previous_file: dataWriteMetadata.file_path,
  pointed_table_statistics_files: [
    {
      "snapshot-id": "3004708926140182071",
      "statistics-path":
        "/warehouse/default/events/metadata/3004708926140182071-6f1c2a9e-4b7d-4e3a-9c51-2d8e0f7a1b34.stats",
      "file-size-in-bytes": "962",
      "file-footer-size-in-bytes": "703",
      "key-metadata": null,
    },
  ],
  pointed_metadata_log_count: 10,
  child_files: [
    ...dataWriteMetadata.child_files,
    "/warehouse/default/events/metadata/3004708926140182071-6f1c2a9e-4b7d-4e3a-9c51-2d8e0f7a1b34.stats",
  ],
};

const partitionStatisticsMetadata = {
  ...tableStatisticsMetadata,
  type: "main_metadata",
  file_path: "/warehouse/default/events/metadata/v12.metadata.json",
  node_id: "/warehouse/default/events/metadata/v12.metadata.json",
  timestamp: "2026-06-12 10:32:30.782000",
  previous_file: tableStatisticsMetadata.file_path,
  pointed_partition_statistics_files: [
    {
      "snapshot-id": "3004708926140182071",
      "statistics-path":
        "/warehouse/default/events/metadata/partition-stats-3004708926140182071-9b2e7c41-5d3a-4f8e-a6b1-0c7d2e9f4a58.parquet",
      "file-size-in-bytes": "4290",
    },
  ],
  pointed_metadata_log_count: 11,
  child_files: [
    ...dataWriteMetadata.child_files,
    "/warehouse/default/events/metadata/partition-stats-3004708926140182071-9b2e7c41-5d3a-4f8e-a6b1-0c7d2e9f4a58.parquet",
  ],
};

const mockResponse = {
  nodes: [
    partitionStatisticsMetadata,
    tableStatisticsMetadata,
    dataWriteMetadata,
    {
      type: "metadata",
      virtual_read: false,
      file_path: "/warehouse/default/events/metadata/v9.metadata.json",
      node_id: "/warehouse/default/events/metadata/v9.metadata.json",
      timestamp: "2026-06-12 10:32:17.777000",
      snapshot_id: "3978455952979011601",
      previous_file: "/warehouse/default/events/metadata/v8.metadata.json",
      last_sequence_number: 5,
      format_version: 2,
      partition_spec_id: 0,
      current_schema_id: 2,
      sort_order_id: 0,
      refs: {
        main: { "snapshot-id": "3978455952979011601", type: "branch" },
        my_test_branch: {
          "snapshot-id": "7633604781669548673",
          type: "branch",
        },
      },
      properties: {
        owner: "root",
        "write.delete.mode": "merge-on-read",
        "write.merge.mode": "merge-on-read",
        "write.parquet.compression-codec": "zstd",
        "write.update.mode": "merge-on-read",
      },
      pointed_snapshots_files: [
        {
          "snapshot-id": "3200045318442131660",
          "manifest-list":
            "/warehouse/default/events/metadata/snap-3200045318442131660-1-8768a6db-e17b-48e0-a758-2b97ea7170ac.avro",
        },
        {
          "snapshot-id": "2170216877480741855",
          "manifest-list":
            "/warehouse/default/events/metadata/snap-2170216877480741855-1-ac0556ac-ac96-42b2-97b5-3f976af9f5c6.avro",
        },
        {
          "snapshot-id": "3037121856853733940",
          "manifest-list":
            "/warehouse/default/events/metadata/snap-3037121856853733940-1-ff9b67d2-2f67-42fe-9e15-de3e66f5d8fa.avro",
        },
        {
          "snapshot-id": "3978455952979011601",
          "manifest-list":
            "/warehouse/default/events/metadata/snap-3978455952979011601-1-38b43092-153e-45d9-b43d-879203cd1549.avro",
        },
        {
          "snapshot-id": "7633604781669548673",
          "manifest-list":
            "/warehouse/default/events/metadata/snap-7633604781669548673-1-39ba9de2-9487-4364-8143-9ed7ad46feb9.avro",
        },
      ],
      pointed_metadata_log_count: 8,
      child_files: [
        "/warehouse/default/events/metadata/snap-3978455952979011601-1-38b43092-153e-45d9-b43d-879203cd1549.avro",
        "/warehouse/default/events/metadata/snap-7633604781669548673-1-39ba9de2-9487-4364-8143-9ed7ad46feb9.avro",
      ],
    },
    {
      type: "metadata",
      virtual_read: false,
      file_path: "/warehouse/default/events/metadata/v8.metadata.json",
      node_id: "/warehouse/default/events/metadata/v8.metadata.json",
      timestamp: "2026-06-12 10:32:15.414000",
      snapshot_id: "3978455952979011601",
      previous_file: "/warehouse/default/events/metadata/v7.metadata.json",
      last_sequence_number: 4,
      format_version: 2,
      partition_spec_id: 0,
      current_schema_id: 2,
      sort_order_id: 0,
      refs: {
        main: { "snapshot-id": "3978455952979011601", type: "branch" },
        my_test_branch: {
          "snapshot-id": "3978455952979011601",
          type: "branch",
        },
      },
      properties: {
        owner: "root",
        "write.delete.mode": "merge-on-read",
        "write.merge.mode": "merge-on-read",
        "write.parquet.compression-codec": "zstd",
        "write.update.mode": "merge-on-read",
      },
      pointed_snapshots_files: [
        {
          "snapshot-id": "3200045318442131660",
          "manifest-list":
            "/warehouse/default/events/metadata/snap-3200045318442131660-1-8768a6db-e17b-48e0-a758-2b97ea7170ac.avro",
        },
        {
          "snapshot-id": "2170216877480741855",
          "manifest-list":
            "/warehouse/default/events/metadata/snap-2170216877480741855-1-ac0556ac-ac96-42b2-97b5-3f976af9f5c6.avro",
        },
        {
          "snapshot-id": "3037121856853733940",
          "manifest-list":
            "/warehouse/default/events/metadata/snap-3037121856853733940-1-ff9b67d2-2f67-42fe-9e15-de3e66f5d8fa.avro",
        },
        {
          "snapshot-id": "3978455952979011601",
          "manifest-list":
            "/warehouse/default/events/metadata/snap-3978455952979011601-1-38b43092-153e-45d9-b43d-879203cd1549.avro",
        },
      ],
      pointed_metadata_log_count: 7,
      child_files: [
        "/warehouse/default/events/metadata/snap-3978455952979011601-1-38b43092-153e-45d9-b43d-879203cd1549.avro",
        "/warehouse/default/events/metadata/snap-3978455952979011601-1-38b43092-153e-45d9-b43d-879203cd1549.avro",
      ],
    },
    {
      type: "metadata",
      virtual_read: false,
      file_path: "/warehouse/default/events/metadata/v7.metadata.json",
      node_id: "/warehouse/default/events/metadata/v7.metadata.json",
      timestamp: "2026-06-12 10:32:12.316000",
      snapshot_id: "3978455952979011601",
      previous_file: "/warehouse/default/events/metadata/v6.metadata.json",
      last_sequence_number: 4,
      format_version: 2,
      partition_spec_id: 0,
      current_schema_id: 2,
      sort_order_id: 0,
      refs: { main: { "snapshot-id": "3978455952979011601", type: "branch" } },
      properties: {
        owner: "root",
        "write.delete.mode": "merge-on-read",
        "write.merge.mode": "merge-on-read",
        "write.parquet.compression-codec": "zstd",
        "write.update.mode": "merge-on-read",
      },
      pointed_snapshots_files: [
        {
          "snapshot-id": "3200045318442131660",
          "manifest-list":
            "/warehouse/default/events/metadata/snap-3200045318442131660-1-8768a6db-e17b-48e0-a758-2b97ea7170ac.avro",
        },
        {
          "snapshot-id": "2170216877480741855",
          "manifest-list":
            "/warehouse/default/events/metadata/snap-2170216877480741855-1-ac0556ac-ac96-42b2-97b5-3f976af9f5c6.avro",
        },
        {
          "snapshot-id": "3037121856853733940",
          "manifest-list":
            "/warehouse/default/events/metadata/snap-3037121856853733940-1-ff9b67d2-2f67-42fe-9e15-de3e66f5d8fa.avro",
        },
        {
          "snapshot-id": "3978455952979011601",
          "manifest-list":
            "/warehouse/default/events/metadata/snap-3978455952979011601-1-38b43092-153e-45d9-b43d-879203cd1549.avro",
        },
      ],
      pointed_metadata_log_count: 6,
      child_files: [
        "/warehouse/default/events/metadata/snap-3978455952979011601-1-38b43092-153e-45d9-b43d-879203cd1549.avro",
      ],
    },
    {
      type: "metadata",
      virtual_read: false,
      file_path: "/warehouse/default/events/metadata/v6.metadata.json",
      node_id: "/warehouse/default/events/metadata/v6.metadata.json",
      timestamp: "2026-06-12 10:32:09.809000",
      snapshot_id: "3037121856853733940",
      previous_file: "/warehouse/default/events/metadata/v5.metadata.json",
      last_sequence_number: 3,
      format_version: 2,
      partition_spec_id: 0,
      current_schema_id: 2,
      sort_order_id: 0,
      refs: { main: { "snapshot-id": "3037121856853733940", type: "branch" } },
      properties: {
        owner: "root",
        "write.delete.mode": "merge-on-read",
        "write.merge.mode": "merge-on-read",
        "write.parquet.compression-codec": "zstd",
        "write.update.mode": "merge-on-read",
      },
      pointed_snapshots_files: [
        {
          "snapshot-id": "3200045318442131660",
          "manifest-list":
            "/warehouse/default/events/metadata/snap-3200045318442131660-1-8768a6db-e17b-48e0-a758-2b97ea7170ac.avro",
        },
        {
          "snapshot-id": "2170216877480741855",
          "manifest-list":
            "/warehouse/default/events/metadata/snap-2170216877480741855-1-ac0556ac-ac96-42b2-97b5-3f976af9f5c6.avro",
        },
        {
          "snapshot-id": "3037121856853733940",
          "manifest-list":
            "/warehouse/default/events/metadata/snap-3037121856853733940-1-ff9b67d2-2f67-42fe-9e15-de3e66f5d8fa.avro",
        },
      ],
      pointed_metadata_log_count: 5,
      child_files: [
        "/warehouse/default/events/metadata/snap-3037121856853733940-1-ff9b67d2-2f67-42fe-9e15-de3e66f5d8fa.avro",
      ],
    },
    {
      type: "metadata",
      virtual_read: false,
      file_path: "/warehouse/default/events/metadata/v5.metadata.json",
      node_id: "/warehouse/default/events/metadata/v5.metadata.json",
      timestamp: "2026-06-12 10:32:09.646000",
      snapshot_id: "2170216877480741855",
      previous_file: "/warehouse/default/events/metadata/v4.metadata.json",
      last_sequence_number: 2,
      format_version: 2,
      partition_spec_id: 0,
      current_schema_id: 2,
      sort_order_id: 0,
      refs: { main: { "snapshot-id": "2170216877480741855", type: "branch" } },
      properties: {
        owner: "root",
        "write.delete.mode": "merge-on-read",
        "write.merge.mode": "merge-on-read",
        "write.parquet.compression-codec": "zstd",
        "write.update.mode": "merge-on-read",
      },
      pointed_snapshots_files: [
        {
          "snapshot-id": "3200045318442131660",
          "manifest-list":
            "/warehouse/default/events/metadata/snap-3200045318442131660-1-8768a6db-e17b-48e0-a758-2b97ea7170ac.avro",
        },
        {
          "snapshot-id": "2170216877480741855",
          "manifest-list":
            "/warehouse/default/events/metadata/snap-2170216877480741855-1-ac0556ac-ac96-42b2-97b5-3f976af9f5c6.avro",
        },
      ],
      pointed_metadata_log_count: 4,
      child_files: [
        "/warehouse/default/events/metadata/snap-2170216877480741855-1-ac0556ac-ac96-42b2-97b5-3f976af9f5c6.avro",
      ],
    },
    {
      type: "metadata",
      virtual_read: false,
      file_path: "/warehouse/default/events/metadata/v4.metadata.json",
      node_id: "/warehouse/default/events/metadata/v4.metadata.json",
      timestamp: "2026-06-12 10:32:05.741000",
      snapshot_id: "3200045318442131660",
      previous_file: "/warehouse/default/events/metadata/v3.metadata.json",
      last_sequence_number: 1,
      format_version: 2,
      partition_spec_id: 0,
      current_schema_id: 2,
      sort_order_id: 0,
      refs: { main: { "snapshot-id": "3200045318442131660", type: "branch" } },
      properties: {
        owner: "root",
        "write.delete.mode": "merge-on-read",
        "write.merge.mode": "merge-on-read",
        "write.parquet.compression-codec": "zstd",
        "write.update.mode": "merge-on-read",
      },
      pointed_snapshots_files: [
        {
          "snapshot-id": "3200045318442131660",
          "manifest-list":
            "/warehouse/default/events/metadata/snap-3200045318442131660-1-8768a6db-e17b-48e0-a758-2b97ea7170ac.avro",
        },
      ],
      pointed_metadata_log_count: 3,
      child_files: [
        "/warehouse/default/events/metadata/snap-3200045318442131660-1-8768a6db-e17b-48e0-a758-2b97ea7170ac.avro",
      ],
    },
    {
      type: "metadata",
      virtual_read: false,
      file_path: "/warehouse/default/events/metadata/v3.metadata.json",
      node_id: "/warehouse/default/events/metadata/v3.metadata.json",
      timestamp: "2026-06-12 10:32:05.718000",
      snapshot_id: "3200045318442131660",
      previous_file: "/warehouse/default/events/metadata/v2.metadata.json",
      last_sequence_number: 1,
      format_version: 2,
      partition_spec_id: 0,
      current_schema_id: 1,
      sort_order_id: 0,
      refs: { main: { "snapshot-id": "3200045318442131660", type: "branch" } },
      properties: {
        owner: "root",
        "write.delete.mode": "merge-on-read",
        "write.merge.mode": "merge-on-read",
        "write.parquet.compression-codec": "zstd",
        "write.update.mode": "merge-on-read",
      },
      pointed_snapshots_files: [
        {
          "snapshot-id": "3200045318442131660",
          "manifest-list":
            "/warehouse/default/events/metadata/snap-3200045318442131660-1-8768a6db-e17b-48e0-a758-2b97ea7170ac.avro",
        },
      ],
      pointed_metadata_log_count: 2,
      child_files: [
        "/warehouse/default/events/metadata/snap-3200045318442131660-1-8768a6db-e17b-48e0-a758-2b97ea7170ac.avro",
      ],
    },
    {
      type: "metadata",
      virtual_read: false,
      file_path: "/warehouse/default/events/metadata/v2.metadata.json",
      node_id: "/warehouse/default/events/metadata/v2.metadata.json",
      timestamp: "2026-06-12 10:31:57.678000",
      snapshot_id: "3200045318442131660",
      previous_file: "/warehouse/default/events/metadata/v1.metadata.json",
      last_sequence_number: 1,
      format_version: 2,
      partition_spec_id: 0,
      current_schema_id: 0,
      sort_order_id: 0,
      refs: { main: { "snapshot-id": "3200045318442131660", type: "branch" } },
      properties: {
        owner: "root",
        "write.delete.mode": "merge-on-read",
        "write.merge.mode": "merge-on-read",
        "write.parquet.compression-codec": "zstd",
        "write.update.mode": "merge-on-read",
      },
      pointed_snapshots_files: [
        {
          "snapshot-id": "3200045318442131660",
          "manifest-list":
            "/warehouse/default/events/metadata/snap-3200045318442131660-1-8768a6db-e17b-48e0-a758-2b97ea7170ac.avro",
        },
      ],
      pointed_metadata_log_count: 1,
      child_files: [
        "/warehouse/default/events/metadata/snap-3200045318442131660-1-8768a6db-e17b-48e0-a758-2b97ea7170ac.avro",
      ],
    },
    {
      type: "metadata",
      virtual_read: false,
      file_path: "/warehouse/default/events/metadata/v1.metadata.json",
      node_id: "/warehouse/default/events/metadata/v1.metadata.json",
      timestamp: "2026-06-12 10:31:41.125000",
      snapshot_id: -1,
      previous_file: null,
      last_sequence_number: 0,
      format_version: 2,
      partition_spec_id: 0,
      current_schema_id: 0,
      sort_order_id: 0,
      refs: {},
      properties: {
        owner: "root",
        "write.delete.mode": "merge-on-read",
        "write.merge.mode": "merge-on-read",
        "write.parquet.compression-codec": "zstd",
        "write.update.mode": "merge-on-read",
      },
      pointed_snapshots_files: null,
      pointed_metadata_log_count: 0,
      child_files: [],
    },
    {
      type: "table_statistics",
      virtual_read: true,
      file_path:
        "/warehouse/default/events/metadata/3004708926140182071-6f1c2a9e-4b7d-4e3a-9c51-2d8e0f7a1b34.stats",
      node_id:
        "/warehouse/default/events/metadata/3004708926140182071-6f1c2a9e-4b7d-4e3a-9c51-2d8e0f7a1b34.stats",
      errors: [],
      warnings: [],
      snapshot_id: "3004708926140182071",
      file_size_in_bytes: "962",
      file_footer_size_in_bytes: "703",
      key_metadata: null,
      blobs: [
        {
          type: "apache-datasketches-theta-v1",
          fields: [1],
          snapshot_id: "3004708926140182071",
          sequence_number: 6,
          properties: { ndv: "9" },
        },
        {
          type: "apache-datasketches-theta-v1",
          fields: [2],
          snapshot_id: "3004708926140182071",
          sequence_number: 6,
          properties: { ndv: "4" },
        },
        {
          type: "apache-datasketches-theta-v1",
          fields: [3],
          snapshot_id: "3004708926140182071",
          sequence_number: 6,
          properties: { ndv: "9" },
        },
        {
          type: "apache-datasketches-theta-v1",
          fields: [4],
          snapshot_id: "3004708926140182071",
          sequence_number: 6,
          properties: { ndv: "3" },
        },
      ],
      child_files: [],
    },
    {
      type: "partition_statistics",
      virtual_read: false,
      file_path:
        "/warehouse/default/events/metadata/partition-stats-3004708926140182071-9b2e7c41-5d3a-4f8e-a6b1-0c7d2e9f4a58.parquet",
      node_id:
        "/warehouse/default/events/metadata/partition-stats-3004708926140182071-9b2e7c41-5d3a-4f8e-a6b1-0c7d2e9f4a58.parquet",
      errors: [],
      warnings: [],
      snapshot_id: "3004708926140182071",
      file_size_in_bytes: "4290",
      partitions_count: 3,
      partitions_with_deletes: 0,
      partition_distribution: {
        data_record_count: { min: 3, avg: 4.666666666666667, max: 7 },
        total_data_file_size_in_bytes: {
          min: "2410",
          avg: "2728.3333333333335",
          max: "3120",
        },
        data_file_count: { min: 1, avg: 1.3333333333333333, max: 2 },
        average_data_file_size_in_bytes: {
          min: "1560",
          avg: "2208.3333333333335",
          max: "2655",
        },
      },
      sampled_partitions: [
        {
          partition: mockPartition(486107, "signup"),
          spec_id: 0,
          data_record_count: 4,
          data_file_count: 1,
          total_data_file_size_in_bytes: "2410",
          position_delete_record_count: 0,
          position_delete_file_count: 0,
          equality_delete_record_count: 0,
          equality_delete_file_count: 0,
          total_record_count: null,
          last_updated_at: 1781520748782,
          last_updated_snapshot_id: "3004708926140182071",
        },
        {
          partition: mockPartition(486107, "logout"),
          spec_id: 0,
          data_record_count: 3,
          data_file_count: 2,
          total_data_file_size_in_bytes: "3120",
          position_delete_record_count: 0,
          position_delete_file_count: 0,
          equality_delete_record_count: 0,
          equality_delete_file_count: 0,
          total_record_count: null,
          last_updated_at: 1781520737777,
          last_updated_snapshot_id: "3004708926140182071",
        },
        {
          partition: mockPartition(486107, "click"),
          spec_id: 0,
          data_record_count: 7,
          data_file_count: 1,
          total_data_file_size_in_bytes: "2655",
          position_delete_record_count: 0,
          position_delete_file_count: 0,
          equality_delete_record_count: 0,
          equality_delete_file_count: 0,
          total_record_count: null,
          last_updated_at: 1781520720102,
          last_updated_snapshot_id: "3004708926140182071",
        },
      ],
      child_files: [],
    },
    {
      type: "snapshot",
      virtual_read: false,
      file_path:
        "/warehouse/default/events/metadata/snap-3004708926140182071-1-b67343c2-fa63-4819-a10e-56c39993e302.avro",
      node_id:
        "/warehouse/default/events/metadata/snap-3004708926140182071-1-b67343c2-fa63-4819-a10e-56c39993e302.avro",
      timestamp: "2026-06-12 10:32:28.782000",
      snapshot_id: "3004708926140182071",
      parent_id: "3978455952979011601",
      operation: "overwrite",
      operation_description: "overwrite",
      action_link: "http://spark-history/history/local-1781260348782/",
      summary: {
        "spark.app.id": "local-1781260348782",
        "replace-partitions": "true",
        my_custom_key:
          "If you have found me, you are searching through IceGraph and doing a great job!",
        "added-data-files": "3",
        "added-records": "12",
        "added-files-size-bytes": "0",
        "changed-partition-count": "3",
        "total-records": "19",
        "total-files-size-bytes": "10737",
        "total-data-files": "10",
        "total-delete-files": "0",
        "total-position-deletes": "0",
        "total-equality-deletes": "0",
      },
      child_files: [
        "/warehouse/default/events/metadata/b67343c2-fa63-4819-a10e-56c39993e302-m0.avro",
        "/warehouse/default/events/metadata/38b43092-153e-45d9-b43d-879203cd1549-m0.avro",
        "/warehouse/default/events/metadata/38b43092-153e-45d9-b43d-879203cd1549-m1.avro",
        "/warehouse/default/events/metadata/ff9b67d2-2f67-42fe-9e15-de3e66f5d8fa-m0.avro",
        "/warehouse/default/events/metadata/ac0556ac-ac96-42b2-97b5-3f976af9f5c6-m0.avro",
      ],
    },
    {
      type: "snapshot",
      virtual_read: false,
      file_path:
        "/warehouse/default/events/metadata/snap-7633604781669548673-1-39ba9de2-9487-4364-8143-9ed7ad46feb9.avro",
      node_id:
        "/warehouse/default/events/metadata/snap-7633604781669548673-1-39ba9de2-9487-4364-8143-9ed7ad46feb9.avro",
      timestamp: "2026-06-12 10:32:17.777000",
      snapshot_id: "7633604781669548673",
      parent_id: "3978455952979011601",
      operation: "overwrite",
      operation_description: "overwrite",
      action_link: "http://spark-history/history/local-1781260337777/",
      summary: {
        "spark.app.id": "local-1781260337777",
        "replace-partitions": "true",
        "added-data-files": "2",
        "added-records": "3",
        "added-files-size-bytes": "0",
        "changed-partition-count": "2",
        "total-records": "10",
        "total-files-size-bytes": "10737",
        "total-data-files": "9",
        "total-delete-files": "0",
        "total-position-deletes": "0",
        "total-equality-deletes": "0",
      },
      child_files: [
        "/warehouse/default/events/metadata/39ba9de2-9487-4364-8143-9ed7ad46feb9-m0.avro",
        "/warehouse/default/events/metadata/38b43092-153e-45d9-b43d-879203cd1549-m0.avro",
        "/warehouse/default/events/metadata/38b43092-153e-45d9-b43d-879203cd1549-m1.avro",
        "/warehouse/default/events/metadata/ff9b67d2-2f67-42fe-9e15-de3e66f5d8fa-m0.avro",
        "/warehouse/default/events/metadata/ac0556ac-ac96-42b2-97b5-3f976af9f5c6-m0.avro",
      ],
    },
    {
      type: "snapshot",
      virtual_read: false,
      file_path:
        "/warehouse/default/events/metadata/snap-3978455952979011601-1-38b43092-153e-45d9-b43d-879203cd1549.avro",
      node_id:
        "/warehouse/default/events/metadata/snap-3978455952979011601-1-38b43092-153e-45d9-b43d-879203cd1549.avro",
      timestamp: "2026-06-12 10:32:12.316000",
      snapshot_id: "3978455952979011601",
      parent_id: "3037121856853733940",
      operation: "overwrite",
      operation_description: "overwrite",
      action_link: "http://spark-history/history/local-1781260332316/",
      summary: {
        "spark.app.id": "local-1781260332316",
        "replace-partitions": "true",
        "added-data-files": "2",
        "deleted-data-files": "1",
        "added-records": "2",
        "deleted-records": "2",
        "added-files-size-bytes": "0",
        "removed-files-size-bytes": "0",
        "changed-partition-count": "2",
        "total-records": "7",
        "total-files-size-bytes": "10737",
        "total-data-files": "7",
        "total-delete-files": "0",
        "total-position-deletes": "0",
        "total-equality-deletes": "0",
      },
      child_files: [
        "/warehouse/default/events/metadata/38b43092-153e-45d9-b43d-879203cd1549-m0.avro",
        "/warehouse/default/events/metadata/38b43092-153e-45d9-b43d-879203cd1549-m1.avro",
        "/warehouse/default/events/metadata/ff9b67d2-2f67-42fe-9e15-de3e66f5d8fa-m0.avro",
        "/warehouse/default/events/metadata/ac0556ac-ac96-42b2-97b5-3f976af9f5c6-m0.avro",
      ],
    },
    {
      type: "snapshot",
      virtual_read: false,
      file_path:
        "/warehouse/default/events/metadata/snap-3037121856853733940-1-ff9b67d2-2f67-42fe-9e15-de3e66f5d8fa.avro",
      node_id:
        "/warehouse/default/events/metadata/snap-3037121856853733940-1-ff9b67d2-2f67-42fe-9e15-de3e66f5d8fa.avro",
      timestamp: "2026-06-12 10:32:09.809000",
      snapshot_id: "3037121856853733940",
      parent_id: "2170216877480741855",
      operation: "append",
      operation_description: "append",
      action_link: "http://spark-history/history/local-1781260329809/",
      summary: {
        "spark.app.id": "local-1781260329809",
        "added-data-files": "2",
        "added-records": "2",
        "added-files-size-bytes": "0",
        "changed-partition-count": "2",
        "total-records": "7",
        "total-files-size-bytes": "10737",
        "total-data-files": "6",
        "total-delete-files": "0",
        "total-position-deletes": "0",
        "total-equality-deletes": "0",
      },
      child_files: [
        "/warehouse/default/events/metadata/ff9b67d2-2f67-42fe-9e15-de3e66f5d8fa-m0.avro",
        "/warehouse/default/events/metadata/ac0556ac-ac96-42b2-97b5-3f976af9f5c6-m0.avro",
        "/warehouse/default/events/metadata/8768a6db-e17b-48e0-a758-2b97ea7170ac-m0.avro",
      ],
    },
    {
      type: "snapshot",
      virtual_read: false,
      file_path:
        "/warehouse/default/events/metadata/snap-2170216877480741855-1-ac0556ac-ac96-42b2-97b5-3f976af9f5c6.avro",
      node_id:
        "/warehouse/default/events/metadata/snap-2170216877480741855-1-ac0556ac-ac96-42b2-97b5-3f976af9f5c6.avro",
      timestamp: "2026-06-12 10:32:09.646000",
      snapshot_id: "2170216877480741855",
      parent_id: "3200045318442131660",
      operation: "append",
      operation_description: "append",
      action_link: "http://spark-history/history/local-1781260329646/",
      summary: {
        "spark.app.id": "local-1781260329646",
        "added-data-files": "2",
        "added-records": "2",
        "added-files-size-bytes": "0",
        "changed-partition-count": "2",
        "total-records": "5",
        "total-files-size-bytes": "0",
        "total-data-files": "4",
        "total-delete-files": "0",
        "total-position-deletes": "0",
        "total-equality-deletes": "0",
      },
      child_files: [
        "/warehouse/default/events/metadata/ac0556ac-ac96-42b2-97b5-3f976af9f5c6-m0.avro",
        "/warehouse/default/events/metadata/8768a6db-e17b-48e0-a758-2b97ea7170ac-m0.avro",
      ],
    },
    {
      type: "snapshot",
      virtual_read: false,
      file_path:
        "/warehouse/default/events/metadata/snap-3200045318442131660-1-8768a6db-e17b-48e0-a758-2b97ea7170ac.avro",
      node_id:
        "/warehouse/default/events/metadata/snap-3200045318442131660-1-8768a6db-e17b-48e0-a758-2b97ea7170ac.avro",
      timestamp: "2026-06-12 10:31:57.678000",
      snapshot_id: "3200045318442131660",
      parent_id: null,
      operation: "overwrite",
      operation_description: "overwrite",
      action_link: "http://spark-history/history/local-1781260317678/",
      summary: {
        "spark.app.id": "local-1781260317678",
        "replace-partitions": "true",
        "added-data-files": "2",
        "added-records": "3",
        "added-files-size-bytes": "0",
        "changed-partition-count": "2",
        "total-records": "3",
        "total-files-size-bytes": "0",
        "total-data-files": "2",
        "total-delete-files": "0",
        "total-position-deletes": "0",
        "total-equality-deletes": "0",
      },
      child_files: [
        "/warehouse/default/events/metadata/8768a6db-e17b-48e0-a758-2b97ea7170ac-m0.avro",
      ],
    },
    {
      type: "manifest",
      virtual_read: false,
      file_path:
        "/warehouse/default/events/metadata/b67343c2-fa63-4819-a10e-56c39993e302-m0.avro",
      node_id:
        "/warehouse/default/events/metadata/b67343c2-fa63-4819-a10e-56c39993e302-m0.avro",
      added_snapshot_id: "3004708926140182071",
      added_snapshot_timestamp: "2026-06-12 10:32:28.782000",
      partitions: [
        mockPartition(486108, "experiment"),
        mockPartition(486108, "experiment1"),
        mockPartition(486108, "experiment2"),
      ],
      total_rows_in_downstream_files: 12,
      existing_child_files: [
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-12/event_name=experiment/00000-33-a03e3636-d49e-4bfd-b6ea-e4e0aeda67b9-00001.parquet",
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-12/event_name=experiment1/00000-33-a03e3636-d49e-4bfd-b6ea-e4e0aeda67b9-00002.parquet",
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-12/event_name=experiment2/00000-33-a03e3636-d49e-4bfd-b6ea-e4e0aeda67b9-00003.parquet",
      ],
      deleted_child_files: [],
      child_files: [
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-12/event_name=experiment/00000-33-a03e3636-d49e-4bfd-b6ea-e4e0aeda67b9-00001.parquet",
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-12/event_name=experiment1/00000-33-a03e3636-d49e-4bfd-b6ea-e4e0aeda67b9-00002.parquet",
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-12/event_name=experiment2/00000-33-a03e3636-d49e-4bfd-b6ea-e4e0aeda67b9-00003.parquet",
      ],
    },
    {
      type: "manifest",
      virtual_read: false,
      file_path:
        "/warehouse/default/events/metadata/39ba9de2-9487-4364-8143-9ed7ad46feb9-m0.avro",
      node_id:
        "/warehouse/default/events/metadata/39ba9de2-9487-4364-8143-9ed7ad46feb9-m0.avro",
      added_snapshot_id: "7633604781669548673",
      added_snapshot_timestamp: "2026-06-12 10:32:17.777000",
      partitions: [
        mockPartition(486109, "audit_fix"),
        mockPartition(486109, "audit_review"),
      ],
      total_rows_in_downstream_files: 3,
      existing_child_files: [
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-13/event_name=audit_fix/00000-22-aaa3b40a-e82d-4c85-9345-369325315d3e-00001.parquet",
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-13/event_name=audit_review/00000-22-aaa3b40a-e82d-4c85-9345-369325315d3e-00002.parquet",
      ],
      deleted_child_files: [],
      child_files: [
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-13/event_name=audit_fix/00000-22-aaa3b40a-e82d-4c85-9345-369325315d3e-00001.parquet",
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-13/event_name=audit_review/00000-22-aaa3b40a-e82d-4c85-9345-369325315d3e-00002.parquet",
      ],
    },
    {
      type: "manifest",
      virtual_read: false,
      file_path:
        "/warehouse/default/events/metadata/38b43092-153e-45d9-b43d-879203cd1549-m0.avro",
      node_id:
        "/warehouse/default/events/metadata/38b43092-153e-45d9-b43d-879203cd1549-m0.avro",
      added_snapshot_id: "3978455952979011601",
      added_snapshot_timestamp: "2026-06-12 10:32:12.316000",
      partitions: [
        mockPartition(486106, "corrected_login"),
        mockPartition(486107, "click"),
      ],
      total_rows_in_downstream_files: 3,
      existing_child_files: [
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=click/00000-3-e1d3c7ba-9be9-416d-9f20-e46f50f81826-00002.parquet",
      ],
      deleted_child_files: [
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-10/event_name=corrected_login/00000-3-e1d3c7ba-9be9-416d-9f20-e46f50f81826-00001.parquet",
      ],
      child_files: [
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-10/event_name=corrected_login/00000-3-e1d3c7ba-9be9-416d-9f20-e46f50f81826-00001.parquet",
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=click/00000-3-e1d3c7ba-9be9-416d-9f20-e46f50f81826-00002.parquet",
      ],
    },
    {
      type: "manifest",
      virtual_read: false,
      file_path:
        "/warehouse/default/events/metadata/38b43092-153e-45d9-b43d-879203cd1549-m1.avro",
      node_id:
        "/warehouse/default/events/metadata/38b43092-153e-45d9-b43d-879203cd1549-m1.avro",
      added_snapshot_id: "3978455952979011601",
      added_snapshot_timestamp: "2026-06-12 10:32:12.316000",
      partitions: [
        mockPartition(486106, "corrected_login"),
        mockPartition(486106, "corrected_purchase"),
      ],
      total_rows_in_downstream_files: 2,
      existing_child_files: [
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-10/event_name=corrected_login/00000-16-00b99685-7437-4e54-aa12-46ca9ce83e02-00001.parquet",
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-10/event_name=corrected_purchase/00000-16-00b99685-7437-4e54-aa12-46ca9ce83e02-00002.parquet",
      ],
      deleted_child_files: [],
      child_files: [
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-10/event_name=corrected_login/00000-16-00b99685-7437-4e54-aa12-46ca9ce83e02-00001.parquet",
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-10/event_name=corrected_purchase/00000-16-00b99685-7437-4e54-aa12-46ca9ce83e02-00002.parquet",
      ],
    },
    {
      type: "manifest",
      virtual_read: false,
      file_path:
        "/warehouse/default/events/metadata/ff9b67d2-2f67-42fe-9e15-de3e66f5d8fa-m0.avro",
      node_id:
        "/warehouse/default/events/metadata/ff9b67d2-2f67-42fe-9e15-de3e66f5d8fa-m0.avro",
      added_snapshot_id: "3037121856853733940",
      added_snapshot_timestamp: "2026-06-12 10:32:09.809000",
      partitions: [
        mockPartition(486107, "logout"),
        mockPartition(486107, "signup"),
      ],
      total_rows_in_downstream_files: 2,
      existing_child_files: [
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=logout/00000-11-cdc1d689-e3cb-43ed-9389-5746e3973b31-00001.parquet",
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=signup/00000-11-cdc1d689-e3cb-43ed-9389-5746e3973b31-00002.parquet",
      ],
      deleted_child_files: [],
      child_files: [
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=logout/00000-11-cdc1d689-e3cb-43ed-9389-5746e3973b31-00001.parquet",
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=signup/00000-11-cdc1d689-e3cb-43ed-9389-5746e3973b31-00002.parquet",
      ],
    },
    {
      type: "manifest",
      virtual_read: false,
      file_path:
        "/warehouse/default/events/metadata/ac0556ac-ac96-42b2-97b5-3f976af9f5c6-m0.avro",
      node_id:
        "/warehouse/default/events/metadata/ac0556ac-ac96-42b2-97b5-3f976af9f5c6-m0.avro",
      added_snapshot_id: "2170216877480741855",
      added_snapshot_timestamp: "2026-06-12 10:32:09.646000",
      partitions: [
        mockPartition(486107, "logout"),
        mockPartition(486107, "signup"),
      ],
      total_rows_in_downstream_files: 2,
      existing_child_files: [
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=logout/00000-8-88fba101-726e-4235-a6a6-18460a99c4a6-00001.parquet",
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=signup/00000-8-88fba101-726e-4235-a6a6-18460a99c4a6-00002.parquet",
      ],
      deleted_child_files: [],
      child_files: [
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=logout/00000-8-88fba101-726e-4235-a6a6-18460a99c4a6-00001.parquet",
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=signup/00000-8-88fba101-726e-4235-a6a6-18460a99c4a6-00002.parquet",
      ],
    },
    {
      type: "manifest",
      virtual_read: false,
      file_path:
        "/warehouse/default/events/metadata/8768a6db-e17b-48e0-a758-2b97ea7170ac-m0.avro",
      node_id:
        "/warehouse/default/events/metadata/8768a6db-e17b-48e0-a758-2b97ea7170ac-m0.avro",
      added_snapshot_id: "3200045318442131660",
      added_snapshot_timestamp: "2026-06-12 10:31:57.678000",
      partitions: [
        mockPartition(486106, "corrected_login"),
        mockPartition(486107, "click"),
      ],
      total_rows_in_downstream_files: 3,
      existing_child_files: [
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-10/event_name=corrected_login/00000-3-e1d3c7ba-9be9-416d-9f20-e46f50f81826-00001.parquet",
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=click/00000-3-e1d3c7ba-9be9-416d-9f20-e46f50f81826-00002.parquet",
      ],
      deleted_child_files: [],
      child_files: [
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-10/event_name=corrected_login/00000-3-e1d3c7ba-9be9-416d-9f20-e46f50f81826-00001.parquet",
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=click/00000-3-e1d3c7ba-9be9-416d-9f20-e46f50f81826-00002.parquet",
      ],
    },
    {
      type: "data",
      virtual_read: true,
      file_path:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-12/event_name=experiment/00000-33-a03e3636-d49e-4bfd-b6ea-e4e0aeda67b9-00001.parquet",
      node_id:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-12/event_name=experiment/00000-33-a03e3636-d49e-4bfd-b6ea-e4e0aeda67b9-00001.parquet",
      format: "PARQUET",
      file_size_in_bytes: "1451",
      row_count: 10,
      partition: mockPartition(486108, "experiment"),
      earliest_appearing_snapshot_id: "3004708926140182071",
      earliest_appearing_snapshot_timestamp: "2026-06-12 10:32:28.782000",
      sort_order_id: 0,
      split_offsets: [4],
      key_metadata: null,
      equality_ids: null,
      readable_metrics: {
        event_id: {
          source_id: 1,
          field_type: "int",
          column_size_in_bytes: "41943040",
          value_count: 10,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: 100,
          upper_bound: 109,
        },
        event_type: {
          source_id: 2,
          field_type: "string",
          column_size_in_bytes: "104857600",
          value_count: 10,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "experiment",
          upper_bound: "experiment",
        },
        event_ts: {
          source_id: 3,
          field_type: "timestamptz",
          column_size_in_bytes: "83886080",
          value_count: 10,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "2025-06-15T12:00:00+00:00",
          upper_bound: "2025-06-15T12:59:59+00:00",
        },
        event_source: {
          source_id: 4,
          field_type: "string",
          column_size_in_bytes: "31457280",
          value_count: 10,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "lab",
          upper_bound: "lab",
        },
      },
      child_files: [],
    },
    {
      type: "data",
      virtual_read: true,
      file_path:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-12/event_name=experiment1/00000-33-a03e3636-d49e-4bfd-b6ea-e4e0aeda67b9-00002.parquet",
      node_id:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-12/event_name=experiment1/00000-33-a03e3636-d49e-4bfd-b6ea-e4e0aeda67b9-00002.parquet",
      format: "PARQUET",
      file_size_in_bytes: "1262",
      row_count: 1,
      partition: mockPartition(486108, "experiment1"),
      earliest_appearing_snapshot_id: "3004708926140182071",
      earliest_appearing_snapshot_timestamp: "2026-06-12 10:32:28.782000",
      sort_order_id: 0,
      split_offsets: [4],
      key_metadata: null,
      equality_ids: null,
      readable_metrics: {
        event_id: {
          source_id: 1,
          field_type: "int",
          column_size_in_bytes: "4194304",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: 110,
          upper_bound: 110,
        },
        event_type: {
          source_id: 2,
          field_type: "string",
          column_size_in_bytes: "11534336",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "experiment1",
          upper_bound: "experiment1",
        },
        event_ts: {
          source_id: 3,
          field_type: "timestamptz",
          column_size_in_bytes: "8388608",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "2025-06-15T12:10:00+00:00",
          upper_bound: "2025-06-15T12:10:00+00:00",
        },
        event_source: {
          source_id: 4,
          field_type: "string",
          column_size_in_bytes: "3145728",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "lab",
          upper_bound: "lab",
        },
      },
      child_files: [],
    },
    {
      type: "data",
      virtual_read: true,
      file_path:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-12/event_name=experiment2/00000-33-a03e3636-d49e-4bfd-b6ea-e4e0aeda67b9-00003.parquet",
      node_id:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-12/event_name=experiment2/00000-33-a03e3636-d49e-4bfd-b6ea-e4e0aeda67b9-00003.parquet",
      format: "PARQUET",
      file_size_in_bytes: "1262",
      row_count: 1,
      partition: mockPartition(486108, "experiment2"),
      earliest_appearing_snapshot_id: "3004708926140182071",
      earliest_appearing_snapshot_timestamp: "2026-06-12 10:32:28.782000",
      sort_order_id: 0,
      split_offsets: [4],
      key_metadata: null,
      equality_ids: null,
      readable_metrics: {
        event_id: {
          source_id: 1,
          field_type: "int",
          column_size_in_bytes: "4194304",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: 111,
          upper_bound: 111,
        },
        event_type: {
          source_id: 2,
          field_type: "string",
          column_size_in_bytes: "11534336",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "experiment2",
          upper_bound: "experiment2",
        },
        event_ts: {
          source_id: 3,
          field_type: "timestamptz",
          column_size_in_bytes: "8388608",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "2025-06-15T12:20:00+00:00",
          upper_bound: "2025-06-15T12:20:00+00:00",
        },
        event_source: {
          source_id: 4,
          field_type: "string",
          column_size_in_bytes: "3145728",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "lab",
          upper_bound: "lab",
        },
      },
      child_files: [],
    },
    {
      type: "data",
      virtual_read: true,
      file_path:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-13/event_name=audit_fix/00000-22-aaa3b40a-e82d-4c85-9345-369325315d3e-00001.parquet",
      node_id:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-13/event_name=audit_fix/00000-22-aaa3b40a-e82d-4c85-9345-369325315d3e-00001.parquet",
      format: "PARQUET",
      file_size_in_bytes: "1255",
      row_count: 1,
      partition: mockPartition(486109, "audit_fix"),
      earliest_appearing_snapshot_id: "7633604781669548673",
      earliest_appearing_snapshot_timestamp: "2026-06-12 10:32:17.777000",
      sort_order_id: 0,
      split_offsets: [4],
      key_metadata: null,
      equality_ids: null,
      readable_metrics: {
        event_id: {
          source_id: 1,
          field_type: "int",
          column_size_in_bytes: "4194304",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: 300,
          upper_bound: 300,
        },
        event_type: {
          source_id: 2,
          field_type: "string",
          column_size_in_bytes: "9437184",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "audit_fix",
          upper_bound: "audit_fix",
        },
        event_ts: {
          source_id: 3,
          field_type: "timestamptz",
          column_size_in_bytes: "8388608",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "2025-06-15T13:15:00+00:00",
          upper_bound: "2025-06-15T13:15:00+00:00",
        },
        event_source: {
          source_id: 4,
          field_type: "string",
          column_size_in_bytes: "5242880",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "audit",
          upper_bound: "audit",
        },
      },
      child_files: [],
    },
    {
      type: "data",
      virtual_read: true,
      file_path:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-13/event_name=audit_review/00000-22-aaa3b40a-e82d-4c85-9345-369325315d3e-00002.parquet",
      node_id:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-13/event_name=audit_review/00000-22-aaa3b40a-e82d-4c85-9345-369325315d3e-00002.parquet",
      format: "PARQUET",
      file_size_in_bytes: "1443",
      row_count: 2,
      partition: mockPartition(486109, "audit_review"),
      earliest_appearing_snapshot_id: "7633604781669548673",
      earliest_appearing_snapshot_timestamp: "2026-06-12 10:32:17.777000",
      sort_order_id: 0,
      split_offsets: [4],
      key_metadata: null,
      equality_ids: null,
      readable_metrics: {
        event_id: {
          source_id: 1,
          field_type: "int",
          column_size_in_bytes: "8388608",
          value_count: 2,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: 301,
          upper_bound: 302,
        },
        event_type: {
          source_id: 2,
          field_type: "string",
          column_size_in_bytes: "25165824",
          value_count: 2,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "audit_review",
          upper_bound: "audit_review",
        },
        event_ts: {
          source_id: 3,
          field_type: "timestamptz",
          column_size_in_bytes: "16777216",
          value_count: 2,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "2025-06-15T13:20:00+00:00",
          upper_bound: "2025-06-15T13:25:00+00:00",
        },
        event_source: {
          source_id: 4,
          field_type: "string",
          column_size_in_bytes: "10485760",
          value_count: 2,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "audit",
          upper_bound: "audit",
        },
      },
      child_files: [],
    },
    {
      type: "data",
      virtual_read: true,
      file_path:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-10/event_name=corrected_login/00000-16-00b99685-7437-4e54-aa12-46ca9ce83e02-00001.parquet",
      node_id:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-10/event_name=corrected_login/00000-16-00b99685-7437-4e54-aa12-46ca9ce83e02-00001.parquet",
      format: "PARQUET",
      file_size_in_bytes: "1283",
      row_count: 1,
      partition: mockPartition(486106, "corrected_login"),
      earliest_appearing_snapshot_id: "3978455952979011601",
      earliest_appearing_snapshot_timestamp: "2026-06-12 10:32:12.316000",
      sort_order_id: 0,
      split_offsets: [4],
      key_metadata: null,
      equality_ids: null,
      readable_metrics: {
        event_id: {
          source_id: 1,
          field_type: "int",
          column_size_in_bytes: "4194304",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: 201,
          upper_bound: 201,
        },
        event_type: {
          source_id: 2,
          field_type: "string",
          column_size_in_bytes: "15728640",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "corrected_login",
          upper_bound: "corrected_login",
        },
        event_ts: {
          source_id: 3,
          field_type: "timestamptz",
          column_size_in_bytes: "8388608",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "2025-06-15T10:30:00+00:00",
          upper_bound: "2025-06-15T10:30:00+00:00",
        },
        event_source: {
          source_id: 4,
          field_type: "string",
          column_size_in_bytes: "10485760",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "correction",
          upper_bound: "correction",
        },
      },
      child_files: [],
    },
    {
      type: "data",
      virtual_read: true,
      file_path:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-10/event_name=corrected_login/00000-3-e1d3c7ba-9be9-416d-9f20-e46f50f81826-00001.parquet",
      node_id:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-10/event_name=corrected_login/00000-3-e1d3c7ba-9be9-416d-9f20-e46f50f81826-00001.parquet",
      format: "PARQUET",
      file_size_in_bytes: "1086",
      row_count: 2,
      partition: mockPartition(486106, "corrected_login"),
      earliest_appearing_snapshot_id: "3200045318442131660",
      earliest_appearing_snapshot_timestamp: "2026-06-12 10:31:57.678000",
      sort_order_id: 0,
      split_offsets: [4],
      key_metadata: null,
      equality_ids: null,
      readable_metrics: {
        event_id: {
          source_id: 1,
          field_type: "int",
          column_size_in_bytes: "8388608",
          value_count: 2,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: 1,
          upper_bound: 2,
        },
        event_type: {
          source_id: 2,
          field_type: "string",
          column_size_in_bytes: "31457280",
          value_count: 2,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "corrected_login",
          upper_bound: "corrected_login",
        },
        event_ts: {
          source_id: 3,
          field_type: "timestamptz",
          column_size_in_bytes: "16777216",
          value_count: 2,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "2025-06-15T10:05:00+00:00",
          upper_bound: "2025-06-15T10:10:00+00:00",
        },
        event_source: {
          source_id: 4,
          field_type: "string",
          column_size_in_bytes: "6291456",
          value_count: 2,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "web",
          upper_bound: "web",
        },
      },
      child_files: [],
    },
    {
      type: "data",
      virtual_read: true,
      file_path:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-10/event_name=corrected_purchase/00000-16-00b99685-7437-4e54-aa12-46ca9ce83e02-00002.parquet",
      node_id:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-10/event_name=corrected_purchase/00000-16-00b99685-7437-4e54-aa12-46ca9ce83e02-00002.parquet",
      format: "PARQUET",
      file_size_in_bytes: "1304",
      row_count: 1,
      partition: mockPartition(486106, "corrected_purchase"),
      earliest_appearing_snapshot_id: "3978455952979011601",
      earliest_appearing_snapshot_timestamp: "2026-06-12 10:32:12.316000",
      sort_order_id: 0,
      split_offsets: [4],
      key_metadata: null,
      equality_ids: null,
      readable_metrics: {
        event_id: {
          source_id: 1,
          field_type: "int",
          column_size_in_bytes: "4194304",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: 202,
          upper_bound: 202,
        },
        event_type: {
          source_id: 2,
          field_type: "string",
          column_size_in_bytes: "18874368",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "corrected_purchase",
          upper_bound: "corrected_purchase",
        },
        event_ts: {
          source_id: 3,
          field_type: "timestamptz",
          column_size_in_bytes: "8388608",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "2025-06-15T10:35:00+00:00",
          upper_bound: "2025-06-15T10:35:00+00:00",
        },
        event_source: {
          source_id: 4,
          field_type: "string",
          column_size_in_bytes: "10485760",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "correction",
          upper_bound: "correction",
        },
      },
      child_files: [],
    },
    {
      type: "data",
      virtual_read: true,
      file_path:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=click/00000-3-e1d3c7ba-9be9-416d-9f20-e46f50f81826-00002.parquet",
      node_id:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=click/00000-3-e1d3c7ba-9be9-416d-9f20-e46f50f81826-00002.parquet",
      format: "PARQUET",
      file_size_in_bytes: "960",
      row_count: 1,
      partition: mockPartition(486107, "click"),
      earliest_appearing_snapshot_id: "3200045318442131660",
      earliest_appearing_snapshot_timestamp: "2026-06-12 10:31:57.678000",
      sort_order_id: 0,
      split_offsets: [4],
      key_metadata: null,
      equality_ids: null,
      readable_metrics: {
        event_id: {
          source_id: 1,
          field_type: "int",
          column_size_in_bytes: "4194304",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: 3,
          upper_bound: 3,
        },
        event_type: {
          source_id: 2,
          field_type: "string",
          column_size_in_bytes: "5242880",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "click",
          upper_bound: "click",
        },
        event_ts: {
          source_id: 3,
          field_type: "timestamptz",
          column_size_in_bytes: "8388608",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "2025-06-15T11:05:00+00:00",
          upper_bound: "2025-06-15T11:05:00+00:00",
        },
        event_source: {
          source_id: 4,
          field_type: "string",
          column_size_in_bytes: "3145728",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "web",
          upper_bound: "web",
        },
      },
      child_files: [],
    },
    {
      type: "data",
      virtual_read: true,
      file_path:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=logout/00000-11-cdc1d689-e3cb-43ed-9389-5746e3973b31-00001.parquet",
      node_id:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=logout/00000-11-cdc1d689-e3cb-43ed-9389-5746e3973b31-00001.parquet",
      format: "PARQUET",
      file_size_in_bytes: "1241",
      row_count: 1,
      partition: mockPartition(486107, "logout"),
      earliest_appearing_snapshot_id: "3037121856853733940",
      earliest_appearing_snapshot_timestamp: "2026-06-12 10:32:09.809000",
      sort_order_id: 0,
      split_offsets: [4],
      key_metadata: null,
      equality_ids: null,
      readable_metrics: {
        event_id: {
          source_id: 1,
          field_type: "int",
          column_size_in_bytes: "4194304",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: 4,
          upper_bound: 4,
        },
        event_type: {
          source_id: 2,
          field_type: "string",
          column_size_in_bytes: "6291456",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "logout",
          upper_bound: "logout",
        },
        event_ts: {
          source_id: 3,
          field_type: "timestamptz",
          column_size_in_bytes: "8388608",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "2025-06-15T11:15:00+00:00",
          upper_bound: "2025-06-15T11:15:00+00:00",
        },
        event_source: {
          source_id: 4,
          field_type: "string",
          column_size_in_bytes: "6291456",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "mobile",
          upper_bound: "mobile",
        },
      },
      child_files: [],
    },
    {
      type: "data",
      virtual_read: true,
      file_path:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=signup/00000-11-cdc1d689-e3cb-43ed-9389-5746e3973b31-00002.parquet",
      node_id:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=signup/00000-11-cdc1d689-e3cb-43ed-9389-5746e3973b31-00002.parquet",
      format: "PARQUET",
      file_size_in_bytes: "1220",
      row_count: 1,
      partition: mockPartition(486107, "signup"),
      earliest_appearing_snapshot_id: "3037121856853733940",
      earliest_appearing_snapshot_timestamp: "2026-06-12 10:32:09.809000",
      sort_order_id: 0,
      split_offsets: [4],
      key_metadata: null,
      equality_ids: null,
      readable_metrics: {
        event_id: {
          source_id: 1,
          field_type: "int",
          column_size_in_bytes: "4194304",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: 5,
          upper_bound: 5,
        },
        event_type: {
          source_id: 2,
          field_type: "string",
          column_size_in_bytes: "6291456",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "signup",
          upper_bound: "signup",
        },
        event_ts: {
          source_id: 3,
          field_type: "timestamptz",
          column_size_in_bytes: "8388608",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "2025-06-15T11:20:00+00:00",
          upper_bound: "2025-06-15T11:20:00+00:00",
        },
        event_source: {
          source_id: 4,
          field_type: "string",
          column_size_in_bytes: "6291456",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "mobile",
          upper_bound: "mobile",
        },
      },
      child_files: [],
    },
    {
      type: "data",
      virtual_read: true,
      file_path:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=logout/00000-8-88fba101-726e-4235-a6a6-18460a99c4a6-00001.parquet",
      node_id:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=logout/00000-8-88fba101-726e-4235-a6a6-18460a99c4a6-00001.parquet",
      format: "PARQUET",
      file_size_in_bytes: "1241",
      row_count: 1,
      partition: mockPartition(486107, "logout"),
      earliest_appearing_snapshot_id: "2170216877480741855",
      earliest_appearing_snapshot_timestamp: "2026-06-12 10:32:09.646000",
      sort_order_id: 0,
      split_offsets: [4],
      key_metadata: null,
      equality_ids: null,
      readable_metrics: {
        event_id: {
          source_id: 1,
          field_type: "int",
          column_size_in_bytes: "4194304",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: 6,
          upper_bound: 6,
        },
        event_type: {
          source_id: 2,
          field_type: "string",
          column_size_in_bytes: "6291456",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "logout",
          upper_bound: "logout",
        },
        event_ts: {
          source_id: 3,
          field_type: "timestamptz",
          column_size_in_bytes: "8388608",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "2025-06-15T11:25:00+00:00",
          upper_bound: "2025-06-15T11:25:00+00:00",
        },
        event_source: {
          source_id: 4,
          field_type: "string",
          column_size_in_bytes: "3145728",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "web",
          upper_bound: "web",
        },
      },
      child_files: [],
    },
    {
      type: "data",
      virtual_read: true,
      file_path:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=signup/00000-8-88fba101-726e-4235-a6a6-18460a99c4a6-00002.parquet",
      node_id:
        "/warehouse/default/events/data/event_ts_hour=2025-06-15-11/event_name=signup/00000-8-88fba101-726e-4235-a6a6-18460a99c4a6-00002.parquet",
      format: "PARQUET",
      file_size_in_bytes: "1220",
      row_count: 1,
      partition: mockPartition(486107, "signup"),
      earliest_appearing_snapshot_id: "2170216877480741855",
      earliest_appearing_snapshot_timestamp: "2026-06-12 10:32:09.646000",
      sort_order_id: 0,
      split_offsets: [4],
      key_metadata: null,
      equality_ids: null,
      readable_metrics: {
        event_id: {
          source_id: 1,
          field_type: "int",
          column_size_in_bytes: "4194304",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: 7,
          upper_bound: 7,
        },
        event_type: {
          source_id: 2,
          field_type: "string",
          column_size_in_bytes: "6291456",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "signup",
          upper_bound: "signup",
        },
        event_ts: {
          source_id: 3,
          field_type: "timestamptz",
          column_size_in_bytes: "8388608",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "2025-06-15T11:30:00+00:00",
          upper_bound: "2025-06-15T11:30:00+00:00",
        },
        event_source: {
          source_id: 4,
          field_type: "string",
          column_size_in_bytes: "3145728",
          value_count: 1,
          null_value_count: 0,
          nan_value_count: null,
          lower_bound: "web",
          upper_bound: "web",
        },
      },
      child_files: [],
    },
  ],
  metadata: {
    "table-name": "default.events",
    metadata_file_path: "/warehouse/default/events/metadata/v12.metadata.json",
    "current-schema-id": 2,
    "current-snapshot-id": "3004708926140182071",
    "current-snapshot": {
      "manifest-list":
        "/warehouse/default/events/metadata/snap-3004708926140182071-1-b67343c2-fa63-4819-a10e-56c39993e302.avro",
      "parent-snapshot-id": "3978455952979011601",
      "schema-id": 2,
      "sequence-number": 6,
      "snapshot-id": "3004708926140182071",
      summary: {
        operation: "overwrite",
        "spark.app.id": "local-1781260348782",
        "replace-partitions": "true",
        my_custom_key:
          "If you have found me, you are searching through IceGraph and doing a great job!",
        "added-data-files": "3",
        "added-records": "12",
        "added-files-size-bytes": "0",
        "changed-partition-count": "3",
        "total-records": "19",
        "total-files-size-bytes": "10737",
        "total-data-files": "10",
        "total-delete-files": "0",
        "total-position-deletes": "0",
        "total-equality-deletes": "0",
      },
      "timestamp-ms": 1781260348782,
    },
    "default-sort-order-id": 0,
    "default-spec-id": 0,
    "format-version": 2,
    "last-column-id": 4,
    "last-partition-id": 1001,
    "last-sequence-number": 6,
    "last-updated-ms": 1781260350782,
    location: "/warehouse/default/events",
    "partition-specs": [
      {
        fields: [
          {
            "field-id": 1000,
            name: "event_ts_hour",
            "source-id": 3,
            transform: "hour",
          },
          {
            "field-id": 1001,
            name: "event_name",
            "source-id": 2,
            transform: "identity",
          },
        ],
        "spec-id": 0,
      },
    ],
    properties: {
      owner: "root",
      comment: "Event records from application activity.",
      "write.delete.mode": "merge-on-read",
      "write.merge.mode": "merge-on-read",
      "write.parquet.compression-codec": "zstd",
      "write.update.mode": "merge-on-read",
    },
    refs: {
      main: { "snapshot-id": "3004708926140182071", type: "branch" },
      my_test_branch: { "snapshot-id": "7633604781669548673", type: "branch" },
    },
    schemas: [
      {
        fields: [
          { id: 1, name: "event_id", required: false, type: "int" },
          { id: 2, name: "event_name", required: false, type: "string" },
          { id: 3, name: "event_ts", required: false, type: "timestamptz" },
        ],
        "schema-id": 0,
        type: "struct",
      },
      {
        fields: [
          { id: 1, name: "event_id", required: false, type: "int" },
          { id: 2, name: "event_name", required: false, type: "string" },
          { id: 3, name: "event_ts", required: false, type: "timestamptz" },
          { id: 4, name: "event_source", required: false, type: "string" },
        ],
        "schema-id": 1,
        type: "struct",
      },
      {
        fields: [
          { id: 1, name: "event_id", required: false, type: "int" },
          { id: 2, name: "event_type", required: false, type: "string" },
          { id: 3, name: "event_ts", required: false, type: "timestamptz" },
          { id: 4, name: "event_source", required: false, type: "string" },
        ],
        "schema-id": 2,
        type: "struct",
      },
    ],
    "sort-orders": [{ fields: [], "order-id": 0 }],
    "table-uuid": "df38cc02-bba5-4471-abeb-b0f153015df3",
  },
  errors: {},
  warnings: {},
};

const MOCK_GRAPH_PROGRESS_RESPONSES = [
  {
    "Collecting snapshots": "in_progress",
    "Collecting metadata files": "pending",
    "Collecting table statistics files": "pending",
    "Collecting partition statistics files": "pending",
    "Collecting manifests": "pending",
    "Collecting data files": "pending",
    "Building graph": "pending",
  },
  {
    "Collecting snapshots": "done",
    "Collecting metadata files": "done",
    "Collecting table statistics files": "done",
    "Collecting partition statistics files": "done",
    "Collecting manifests": "done",
    "Collecting data files": "done",
    "Building graph": "in_progress",
  },
];

const METADATA_NODE_TYPES = new Set(["main_metadata", "metadata"]);
const REACHABLE_NODE_TYPES = new Set(["snapshot", "manifest"]);
const graphJobs = new Map();

const MOCK_ASSISTANT_MAX_CONTEXT_CHARACTERS = 200000;
const MOCK_ASSISTANT_WORDS_PER_POLL = 6;
const MOCK_ASSISTANT_TOKEN = "mock-assistant-token";
const MOCK_ASSISTANT_MAX_JOBS = 20;
const assistantJobs = new Map();
let nextAssistantJobId = 0;

const describeAssistantContext = (context) => {
  let parsedContext;
  try {
    parsedContext = JSON.parse(context);
  } catch {
    return [];
  }
  if (typeof parsedContext !== "object" || parsedContext === null) return [];
  const parts = [];
  if (parsedContext.metadata) parts.push("table metadata");
  if (parsedContext.errors || parsedContext.warnings) parts.push("issues");
  if (
    typeof parsedContext.snapshots === "object" &&
    parsedContext.snapshots !== null
  ) {
    parts.push(`${Object.keys(parsedContext.snapshots).length} snapshots`);
  }
  if (Array.isArray(parsedContext.nodes)) {
    parts.push(`${parsedContext.nodes.length} graph nodes`);
  }
  return parts;
};

const buildMockAssistantAnswer = ({ context, messages }, characters) => {
  const question = messages.at(-1).content;
  const contextParts = describeAssistantContext(context);
  const historyCount = messages.length - 1;
  const sentContext =
    contextParts.length > 0 ? contextParts.join(", ") : "no table context";
  const sentHistory =
    historyCount > 0
      ? `${historyCount} earlier messages of history`
      : "no history";

  return [
    "This is a demo answer, no AI model is connected.",
    "",
    `You asked: "${question}"`,
    "",
    `Sent with this question: ${sentContext}, and ${sentHistory} (${characters.toLocaleString("en-US")} ${characters === 1 ? "character" : "characters"}).`,
    "",
    "With a model configured on the server, the answer would explain the table using this context.",
  ].join("\n");
};

const tableStatisticsForMetadata = (metadataPath) => {
  const metadataNode = mockResponse.nodes.find(
    (node) => node.file_path === metadataPath,
  );
  return (metadataNode?.pointed_table_statistics_files ?? []).map((entry) => {
    const statisticsNode = mockResponse.nodes.find(
      (node) => node.file_path === entry["statistics-path"],
    );
    return {
      ...entry,
      "blob-metadata": (statisticsNode?.blobs ?? []).map((blob) => ({
        type: blob.type,
        "snapshot-id": blob.snapshot_id,
        "sequence-number": blob.sequence_number,
        fields: blob.fields,
        properties: blob.properties,
      })),
    };
  });
};

mockResponse.metadata.statistics = tableStatisticsForMetadata(
  mockResponse.metadata.metadata_file_path,
);

const partitionStatisticsForMetadata = (metadataPath) => {
  const metadataNode = mockResponse.nodes.find(
    (node) => node.file_path === metadataPath,
  );
  const entry = metadataNode?.pointed_partition_statistics_files?.find(
    (entry) => entry["snapshot-id"] === metadataNode.snapshot_id,
  );
  const statistics = mockResponse.nodes.find(
    (node) =>
      node.type === "partition_statistics" &&
      node.file_path === entry?.["statistics-path"],
  );
  if (!statistics) return undefined;
  return {
    file_path: statistics.file_path,
    snapshot_id: statistics.snapshot_id,
    file_size_in_bytes: statistics.file_size_in_bytes,
    partitions_count: statistics.partitions_count,
    partitions_with_deletes: statistics.partitions_with_deletes,
    partition_distribution: statistics.partition_distribution,
    errors: statistics.errors,
    warnings: statistics.warnings,
  };
};

mockResponse.metadata["partition-statistics"] =
  partitionStatisticsMetadata.pointed_partition_statistics_files;
mockResponse.metadata["current-partition-statistics"] =
  partitionStatisticsForMetadata(mockResponse.metadata.metadata_file_path);

const snapshotTimestamp = (snapshotId) =>
  mockResponse.nodes.find(
    (node) => node.type === "snapshot" && node.snapshot_id === snapshotId,
  )?.timestamp;

const metadataForNode = (node) => {
  if (node.file_path === mockResponse.metadata.metadata_file_path) {
    return mockResponse.metadata;
  }

  const snapshot = mockResponse.nodes.find(
    (candidate) =>
      candidate.type === "snapshot" &&
      candidate.snapshot_id === node.snapshot_id,
  );
  const schemas = mockResponse.metadata.schemas.filter(
    (schema) => schema["schema-id"] <= node.current_schema_id,
  );
  return {
    ...mockResponse.metadata,
    metadata_file_path: node.file_path,
    statistics: tableStatisticsForMetadata(node.file_path),
    "partition-statistics": node.pointed_partition_statistics_files ?? [],
    "current-schema-id": node.current_schema_id,
    "current-snapshot-id": node.snapshot_id,
    "current-partition-statistics": partitionStatisticsForMetadata(
      node.file_path,
    ),
    "current-snapshot": snapshot
      ? {
          "manifest-list": snapshot.file_path,
          "parent-snapshot-id": snapshot.parent_id,
          "schema-id": node.current_schema_id,
          "snapshot-id": snapshot.snapshot_id,
          summary: { operation: snapshot.operation, ...snapshot.summary },
          "timestamp-ms": Date.parse(
            `${snapshot.timestamp.replace(" ", "T")}Z`,
          ),
        }
      : null,
    "last-sequence-number": node.last_sequence_number,
    "last-column-id": Math.max(
      ...schemas.flatMap((schema) => schema.fields.map((field) => field.id)),
    ),
    "last-updated-ms": Date.parse(`${node.timestamp.replace(" ", "T")}Z`),
    properties: node.properties,
    refs: node.refs,
    schemas,
  };
};

const metadataNodeAtSnapshot = (snapshotId) => {
  const isLatestSnapshot =
    snapshotId === mockResponse.metadata["current-snapshot-id"];
  const endTime =
    snapshotId && !isLatestSnapshot ? snapshotTimestamp(snapshotId) : "\uffff";
  return mockResponse.nodes
    .filter(
      (node) => METADATA_NODE_TYPES.has(node.type) && node.timestamp <= endTime,
    )
    .sort((first, second) =>
      second.timestamp.localeCompare(first.timestamp),
    )[0];
};

const buildRangeGraph = ({ startSnapshotId, endSnapshotId }) => {
  const startTime = startSnapshotId ? snapshotTimestamp(startSnapshotId) : "";
  const endTime = endSnapshotId ? snapshotTimestamp(endSnapshotId) : "\uffff";
  const endMetadataTime =
    metadataNodeAtSnapshot(endSnapshotId)?.timestamp ?? endTime;
  const nodesByPath = new Map(
    mockResponse.nodes.map((node) => [node.file_path, node]),
  );
  const keptNodes = new Map();
  const keep = (node) => {
    if (!node || keptNodes.has(node.file_path)) return;
    keptNodes.set(node.file_path, node);
    if (METADATA_NODE_TYPES.has(node.type)) {
      node.child_files.forEach((path) => {
        const child = nodesByPath.get(path);
        if (
          child?.type === "table_statistics" ||
          child?.type === "partition_statistics"
        ) {
          keep(child);
        }
      });
      return;
    }
    if (!REACHABLE_NODE_TYPES.has(node.type)) return;
    node.child_files.forEach((path) => keep(nodesByPath.get(path)));
  };
  mockResponse.nodes
    .filter(
      (node) =>
        (node.type === "snapshot" || METADATA_NODE_TYPES.has(node.type)) &&
        node.timestamp >= startTime &&
        node.timestamp <=
          (METADATA_NODE_TYPES.has(node.type) ? endMetadataTime : endTime),
    )
    .forEach(keep);

  const nodes = [...keptNodes.values()];
  const newestMetadata = nodes
    .filter((node) => METADATA_NODE_TYPES.has(node.type))
    .sort((first, second) =>
      second.timestamp.localeCompare(first.timestamp),
    )[0];
  return {
    ...mockResponse,
    metadata: newestMetadata
      ? metadataForNode(newestMetadata)
      : mockResponse.metadata,
    nodes: nodes.map((node) =>
      METADATA_NODE_TYPES.has(node.type)
        ? {
            ...node,
            type: node === newestMetadata ? "main_metadata" : "metadata",
          }
        : node,
    ),
  };
};

const partitionFilesJobs = new Map();

const buildPartitionFiles = ({ snapshotId, filters }) => {
  const nodesByPath = new Map(
    mockResponse.nodes.map((node) => [node.node_id ?? node.file_path, node]),
  );
  const snapshot = mockResponse.nodes.find(
    (node) => node.type === "snapshot" && node.snapshot_id === snapshotId,
  );
  if (!snapshot) return null;
  const hourPartitionValue = (hours) =>
    new Date(hours * 3600000).toISOString().slice(0, 13).replace("T", "-");
  const withTimePartitionValues = (file) => ({
    ...file,
    partition: (file.partition ?? []).map((field) =>
      field.name === "event_ts_hour"
        ? { ...field, formatted_value: hourPartitionValue(field.value) }
        : field,
    ),
  });
  const normalizedFilters = Object.entries(filters).map(([name, value]) => [
    name,
    name === "event_ts_hour"
      ? value.trim().replace(/^(\d{4}-\d{2}-\d{2})[ T]/, "$1-")
      : value,
  ]);
  const matchesFilters = (file) =>
    normalizedFilters.every(([name, value]) =>
      file.partition.some(
        (field) =>
          field.name === name && String(field.formatted_value) === value,
      ),
    );
  const manifests = [];
  const files = new Map();
  for (const manifestPath of snapshot.child_files) {
    const manifest = nodesByPath.get(manifestPath);
    if (manifest?.type !== "manifest") continue;
    const deleted = new Set(manifest.deleted_child_files ?? []);
    const children = manifest.child_files
      .filter((childPath) => !deleted.has(childPath))
      .map((childPath) => nodesByPath.get(childPath))
      .filter(Boolean)
      .map(withTimePartitionValues)
      .filter(matchesFilters);
    if (children.length === 0) continue;
    const childIds = children.map((child) => child.node_id ?? child.file_path);
    const partitions = [
      ...new Map(
        children.map((child) => [
          JSON.stringify(child.partition),
          child.partition,
        ]),
      ).values(),
    ];
    manifests.push({
      ...manifest,
      partitions,
      child_files: childIds,
      existing_child_files: childIds,
      deleted_child_files: [],
      partition_spec_id: 0,
      partition_match: "matched",
    });
    children.forEach((child) =>
      files.set(child.node_id ?? child.file_path, {
        ...child,
        partition_spec_id: 0,
        partition_match: "matched",
      }),
    );
  }
  const specFields = mockResponse.metadata["partition-specs"][0].fields;
  return {
    nodes: [
      { ...snapshot, child_files: manifests.map((node) => node.file_path) },
      ...manifests,
      ...files.values(),
    ],
    summary: {
      table_name: "default.events",
      snapshot_id: snapshotId,
      snapshot_timestamp: snapshot.timestamp,
      format_version: mockResponse.metadata["format-version"],
      filters: Object.entries(filters).map(([name, value]) => {
        const field = specFields.find((candidate) => candidate.name === name);
        return {
          name,
          field_id: field?.["field-id"] ?? 0,
          transform: field?.transform ?? "identity",
          source_name: null,
          result_type: field?.transform === "identity" ? "string" : "int",
          value,
        };
      }),
      undecided_spec_ids: [],
      undecided_files_count: 0,
    },
    errors: {},
    warnings: {},
  };
};

export const handlers = [
  http.get("/api/v1/desktop/settings", () => {
    return HttpResponse.json({ error: "Not found" }, { status: 404 });
  }),

  http.get("/api/v1/tables", () => {
    return HttpResponse.json({
      tables: ["default.events"],
      include_none_iceberg_catalogs: false,
      browser_refresh_seconds: 82800,
    });
  }),

  http.get("/api/v1/graph-metadata-file/:tableName", ({ request }) => {
    const endSnapshotId = new URL(request.url).searchParams.get(
      "end_snapshot_id",
    );
    return HttpResponse.json({
      metadata_file: metadataNodeAtSnapshot(endSnapshotId)?.file_path,
    });
  }),

  http.get("/api/v1/snapshot-map/:tableName", () => {
    return HttpResponse.json({
      snapshots: Object.fromEntries(
        mockResponse.nodes
          .filter((node) => node.type === "snapshot")
          .map((node) => [
            node.timestamp,
            { snapshot_id: node.snapshot_id, operation: node.operation },
          ]),
      ),
      next_before_snapshot_id: null,
    });
  }),

  http.get("/api/v1/table-metadata/:tableName", () => {
    return HttpResponse.json({ ...mockResponse.metadata, warnings: {} });
  }),

  http.get("/api/v1/table-description", ({ request }) => {
    const { metadata } = mockResponse;
    return HttpResponse.json({
      schema: metadata.schemas.at(-1),
      partitions: metadata["partition-specs"][0].fields.map((field) => ({
        name: field.name,
        value: field.transform,
        comment: "",
      })),
      sections: [
        {
          title: "Detailed Table Information",
          rows: [
            {
              name: "Name",
              value: new URL(request.url).searchParams.get("table_name"),
              comment: "",
            },
            { name: "Location", value: metadata.location, comment: "" },
            { name: "Provider", value: "iceberg", comment: "" },
          ],
        },
      ],
      properties: metadata.properties,
      warnings: {},
    });
  }),

  http.get("/api/v1/assistant", () => {
    return HttpResponse.json({
      enabled: true,
      max_context_characters: MOCK_ASSISTANT_MAX_CONTEXT_CHARACTERS,
    });
  }),

  http.post("/api/v1/assistant/messages", async ({ request }) => {
    const body = await request.json();
    const characters =
      body.context.length +
      body.messages.reduce(
        (total, message) => total + message.content.length,
        0,
      );
    if (characters > MOCK_ASSISTANT_MAX_CONTEXT_CHARACTERS) {
      return HttpResponse.json(
        {
          error: `The selected context and conversation are ${characters} characters, above the limit of ${MOCK_ASSISTANT_MAX_CONTEXT_CHARACTERS}. Select fewer context options or clear the conversation.`,
        },
        { status: 413 },
      );
    }

    if (assistantJobs.size >= MOCK_ASSISTANT_MAX_JOBS) {
      assistantJobs.delete(assistantJobs.keys().next().value);
    }
    nextAssistantJobId += 1;
    const key = `mock-assistant-${nextAssistantJobId}`;
    assistantJobs.set(key, {
      words: buildMockAssistantAnswer(body, characters).split(" "),
      sentWords: 0,
    });
    return HttpResponse.json(
      {
        key,
        status: "processing",
        "X-IceGraph-Job-Token": MOCK_ASSISTANT_TOKEN,
      },
      { status: 202 },
    );
  }),

  http.get("/api/v1/assistant/messages/:key", ({ params, request }) => {
    const job = assistantJobs.get(params.key);
    if (
      !job ||
      request.headers.get("X-IceGraph-Job-Token") !== MOCK_ASSISTANT_TOKEN
    ) {
      return HttpResponse.json({ error: "Job not found" }, { status: 404 });
    }
    job.sentWords = Math.min(
      job.sentWords + MOCK_ASSISTANT_WORDS_PER_POLL,
      job.words.length,
    );
    const answer = job.words.slice(0, job.sentWords).join(" ");
    if (job.sentWords < job.words.length) {
      return HttpResponse.json(
        { key: params.key, status: "processing", answer },
        { status: 202 },
      );
    }

    assistantJobs.delete(params.key);
    return HttpResponse.json({ key: params.key, status: "completed", answer });
  }),

  http.post("/api/v1/graph-data", async ({ request }) => {
    const form = new URLSearchParams(await request.text());
    const range = {
      startSnapshotId: form.get("start_snapshot_id") ?? "",
      endSnapshotId: form.get("end_snapshot_id") ?? "",
    };
    const key = `default_events_${range.startSnapshotId || "None"}_${range.endSnapshotId || "None"}`;
    graphJobs.set(key, { range, progressIndex: 0 });
    return HttpResponse.json(
      { key, status: "processing", "X-IceGraph-Job-Token": "mock-token" },
      { status: 202 },
    );
  }),

  http.get("/api/v1/graph-data/:key", ({ params }) => {
    const job = graphJobs.get(params.key);
    if (!job) {
      return HttpResponse.json({ error: "Unknown graph job" }, { status: 404 });
    }
    const stages = MOCK_GRAPH_PROGRESS_RESPONSES[job.progressIndex];
    if (stages) {
      job.progressIndex += 1;
      return HttpResponse.json(
        { key: params.key, status: "processing", stages },
        { status: 202 },
      );
    }

    return HttpResponse.json(buildRangeGraph(job.range));
  }),
  http.post("/api/v1/partition-files", async ({ request }) => {
    const form = new URLSearchParams(await request.text());
    const key = `partition_${String(partitionFilesJobs.size)}`;
    partitionFilesJobs.set(key, {
      snapshotId:
        form.get("snapshot_id") ?? mockResponse.metadata["current-snapshot-id"],
      filters: JSON.parse(form.get("filters") ?? "{}"),
    });
    return HttpResponse.json(
      { key, status: "processing", "X-IceGraph-Job-Token": "mock-token" },
      { status: 202 },
    );
  }),

  http.get("/api/v1/partition-files/:key", ({ params }) => {
    const job = partitionFilesJobs.get(params.key);
    const result = job ? buildPartitionFiles(job) : null;
    if (!result) {
      return HttpResponse.json(
        { error: "Unknown partition files job or snapshot" },
        { status: 404 },
      );
    }
    return HttpResponse.json(result);
  }),
];
