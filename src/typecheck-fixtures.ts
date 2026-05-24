import type { CreateBreakerConfig } from "./types";

const createBreakerConfigWithDefaultSQLitePath: CreateBreakerConfig = {
  sqlite: { autoPurge: false },
};

void createBreakerConfigWithDefaultSQLitePath;
