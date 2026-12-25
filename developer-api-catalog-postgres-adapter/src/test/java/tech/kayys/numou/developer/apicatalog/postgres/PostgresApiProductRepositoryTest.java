package tech.kayys.numou.developer.apicatalog.postgres;

import static org.assertj.core.api.Assertions.*;

import org.flywaydb.core.Flyway;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.smallrye.mutiny.Uni;
import tech.kayys.numou.foundation.application.context.ActorId;
import tech.kayys.numou.foundation.application.context.ExecutionContext;
import org.junit.jupiter.api.*;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import tech.kayys.numou.developer.apicatalog.domain.*;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import javax.sql.DataSource;
import java.io.PrintWriter;
import java.sql.*;
import java.time.Instant;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.logging.Logger;

@Testcontainers(disabledWithoutDocker=true)
class PostgresApiProductRepositoryTest {
 @Container static final PostgreSQLContainer<?> POSTGRES=new PostgreSQLContainer<>("postgres:16-alpine")
  .withDatabaseName("api_catalog").withUsername("migration_owner").withPassword("migration_owner");
 static PGSimpleDataSource owner;static DataSource runtime;
 PostgresApiProductRepository repository;ApiCatalogJdbcTransactionManager transactions;PostgresApiArtifactRegistryInventory registryInventory;
 static final Instant NOW=Instant.parse("2026-11-04T10:00:00Z");

 @BeforeAll static void migrate()throws Exception{
  owner=new PGSimpleDataSource();owner.setURL(POSTGRES.getJdbcUrl());owner.setUser(POSTGRES.getUsername());owner.setPassword(POSTGRES.getPassword());
  Flyway.configure().dataSource(owner).locations("classpath:db/migration/api-catalog").load().migrate();
  try(Connection c=owner.getConnection();Statement s=c.createStatement()){
   s.execute("CREATE ROLE api_catalog_runtime NOLOGIN NOBYPASSRLS");
   s.execute("CREATE TABLE platform_outbox (entry_id uuid PRIMARY KEY,event_id uuid NOT NULL UNIQUE,tenant_id uuid,event_type text NOT NULL,payload jsonb NOT NULL,created_at timestamptz NOT NULL,available_at timestamptz NOT NULL,attempts integer NOT NULL DEFAULT 0,locked_until timestamptz,published_at timestamptz,last_error text)");
   s.execute("GRANT USAGE ON SCHEMA public TO api_catalog_runtime");
   s.execute("GRANT SELECT,INSERT,UPDATE ON developer_api_products,developer_api_versions,developer_api_scopes,developer_api_artifacts TO api_catalog_runtime");
   s.execute("GRANT SELECT,INSERT,UPDATE ON developer_api_artifact_reconciliation_runs,developer_api_artifact_reconciliation_findings TO api_catalog_runtime");
   s.execute("GRANT SELECT,INSERT,UPDATE ON developer_api_artifact_reconciliation_observations TO api_catalog_runtime");
   s.execute("GRANT SELECT,INSERT ON developer_api_artifact_reconciliation_page_receipts TO api_catalog_runtime");
   s.execute("GRANT SELECT,INSERT ON developer_api_artifact_reconciliation_prepared_pages TO api_catalog_runtime");
   s.execute("GRANT SELECT,INSERT,UPDATE,DELETE,TRUNCATE ON developer_api_artifact_cleanup_audit TO api_catalog_runtime");
   s.execute("GRANT SELECT,INSERT ON platform_outbox TO api_catalog_runtime");
  }
  runtime=new RoleDataSource(owner);
 }
 @BeforeEach void setup(){transactions=new ApiCatalogJdbcTransactionManager(runtime);repository=new PostgresApiProductRepository(transactions);registryInventory=new PostgresApiArtifactRegistryInventory(transactions);}

 @Test void reconciliationRetryScheduleIsTenantScopedFencedAndResetsAfterSuccess(){
  TenantId tenant=TenantId.generate(), otherTenant=TenantId.generate();
  UUID runId=UUID.randomUUID(), terminalRunId=UUID.randomUUID();
  var ledger=new PostgresArtifactReconciliationLedger(transactions);
  Instant now=Instant.now();
  var start=new tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.RunStart(
    runId,tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.ScanMode.FULL,
    "scheduler-test","retry-schedule",now);
  ledger.start(tenant,start).await().indefinitely();
  assertThat(ledger.findDueRuns(tenant,now.plusSeconds(1),10).await().indefinitely())
    .extracting(tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.ScheduledRun::runId)
    .containsExactly(runId);
  assertThat(ledger.findDueRuns(otherTenant,now.plusSeconds(1),10).await().indefinitely()).isEmpty();

  UUID firstToken=UUID.randomUUID();
  ledger.claimLease(tenant,runId,"retry-test",firstToken,now,now.plus(Duration.ofMinutes(2))).await().indefinitely();
  ledger.recordFailure(tenant,runId,firstToken,"PROVIDER_TIMEOUT",now.plus(Duration.ofMinutes(1)),false,now)
    .await().indefinitely();
  var retry=ledger.findRetryState(tenant,runId).await().indefinitely();
  assertThat(retry.consecutiveFailures()).isEqualTo(1);
  assertThat(retry.lastFailureCode()).isEqualTo("PROVIDER_TIMEOUT");
  assertThat(ledger.findDueRuns(tenant,now.plusSeconds(30),10).await().indefinitely()).isEmpty();
  assertThat(ledger.findDueRuns(tenant,now.plus(Duration.ofMinutes(2)),10).await().indefinitely())
    .extracting(tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.ScheduledRun::runId)
    .containsExactly(runId);

  UUID secondToken=UUID.randomUUID();
  ledger.claimLease(tenant,runId,"retry-test-recovery",secondToken,now.plus(Duration.ofMinutes(2)),now.plus(Duration.ofMinutes(4)))
    .await().indefinitely();
  ledger.recordSuccess(tenant,runId,secondToken,now.plus(Duration.ofMinutes(2))).await().indefinitely();
  var reset=ledger.findRetryState(tenant,runId).await().indefinitely();
  assertThat(reset.consecutiveFailures()).isZero();
  assertThat(reset.lastFailureCode()).isNull();

  ledger.start(tenant,new tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.RunStart(
    terminalRunId,tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.ScanMode.STORAGE_TO_REGISTRY,
    "scheduler-test","terminal-retry",now)).await().indefinitely();
  UUID terminalToken=UUID.randomUUID();
  ledger.claimLease(tenant,terminalRunId,"retry-test-terminal",terminalToken,now,now.plus(Duration.ofMinutes(2)))
    .await().indefinitely();
  ledger.recordFailure(tenant,terminalRunId,terminalToken,"INVALID_PROVIDER_CONFIGURATION",now,true,now)
    .await().indefinitely();
  assertThat(ledger.find(tenant,terminalRunId).await().indefinitely().state())
    .isEqualTo(tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.RunState.FAILED);
 }

 @Test void preparedReconciliationPageIsDurableFencedAndConsumedOnlyByMatchingReceipt(){
  TenantId tenant=TenantId.generate();UUID runId=UUID.randomUUID();
  var ledger=new PostgresArtifactReconciliationLedger(transactions);
  Instant now=Instant.now();
  var start=new tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.RunStart(
    runId,tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.ScanMode.STORAGE_TO_REGISTRY,
    "worker","prepared-page-test",now);
  ledger.start(tenant,start).await().indefinitely();
  UUID firstToken=UUID.randomUUID();
  var firstLease=ledger.claimLease(tenant,runId,"prepared-worker",firstToken,now,now.plus(Duration.ofMinutes(2)))
    .await().indefinitely();
  var page=new tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.PageCommit(
    runId,firstLease.revision(),tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.PageSource.STORAGE,
    "prepared-page-0001",null,"storage-cursor-1",false,0,List.of(),now);
  var store=new PostgresPreparedReconciliationPageStore(transactions,
    new ObjectMapper().registerModule(new JavaTimeModule()));
  store.save(tenant,firstToken,page).await().indefinitely();
  var pending=store.findPending(tenant,runId).await().indefinitely();
  assertThat(pending).isPresent();
  assertThat(pending.orElseThrow().idempotencyKey()).isEqualTo(page.idempotencyKey());
  assertThat(pending.orElseThrow().findings()).isEmpty();
  assertThat(store.findPending(TenantId.generate(),runId).await().indefinitely()).isEmpty();

  var altered=new tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.PageCommit(
    runId,page.expectedRevision(),tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.PageSource.STORAGE,
    "prepared-page-0001",null,"different-cursor",false,0,List.of(),now);
  assertThatThrownBy(()->store.save(tenant,firstToken,altered).await().indefinitely())
    .isInstanceOf(IllegalArgumentException.class)
    .hasMessageContaining("different evidence");

  ledger.releaseLease(tenant,runId,firstToken,now).await().indefinitely();
  Instant takeoverAt=Instant.now();
  UUID secondToken=UUID.randomUUID();
  var secondLease=ledger.claimLease(tenant,runId,"prepared-worker-recovery",secondToken,
    takeoverAt,takeoverAt.plus(Duration.ofMinutes(2))).await().indefinitely();
  assertThatThrownBy(()->store.save(tenant,firstToken,page).await().indefinitely())
    .isInstanceOf(RuntimeException.class);
  var recovered=store.findPending(tenant,runId).await().indefinitely().orElseThrow();
  var rebased=new tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.PageCommit(
    recovered.runId(),secondLease.revision(),recovered.source(),recovered.idempotencyKey(),
    recovered.sourceCursor(),recovered.continuationCursor(),recovered.sourceComplete(),
    recovered.objectsInspected(),recovered.findings(),recovered.observedAt());
  ledger.commitPage(tenant,secondToken,rebased).await().indefinitely();
  assertThat(store.findPending(tenant,runId).await().indefinitely()).isEmpty();
 }

 @Test void reconciliationOperationalSnapshotIsTenantScopedAndReportsDueAndLeaseState(){
  TenantId tenant=TenantId.generate(), otherTenant=TenantId.generate();
  UUID runId=UUID.randomUUID();
  Instant now=Instant.now();
  var ledger=new PostgresArtifactReconciliationLedger(transactions);
  ledger.start(tenant,new tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.RunStart(
    runId,tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.ScanMode.FULL,
    "operations-test","ops-snapshot",now)).await().indefinitely();
  UUID token=UUID.randomUUID();
  ledger.claimLease(tenant,runId,"operations-test",token,now,now.plus(Duration.ofMinutes(2)))
    .await().indefinitely();
  var snapshots=new PostgresReconciliationOperationalSnapshot(transactions);
  var own=snapshots.capture(tenant,now.plusSeconds(1)).await().indefinitely();
  var other=snapshots.capture(otherTenant,now.plusSeconds(1)).await().indefinitely();
  assertThat(own.dueRunCount()).isEqualTo(1);
  assertThat(own.activeLeaseCount()).isEqualTo(1);
  assertThat(own.expiredLeaseCount()).isZero();
  assertThat(own.pendingPreparedPageCount()).isZero();
  assertThat(other.dueRunCount()).isZero();
  assertThat(other.activeLeaseCount()).isZero();
  assertThat(other.pendingPreparedPageCount()).isZero();
 }

@Test void reconciliationLedgerIsTenantIsolatedAndObservationsAreAppendOnly() throws Exception {
  TenantId tenant=TenantId.generate();
  UUID runId=UUID.randomUUID(),findingId=UUID.randomUUID(),observationId=UUID.randomUUID();
  String findingKey="a".repeat(64);
  try(Connection connection=runtime.getConnection()){
   connection.setAutoCommit(false);
   try(PreparedStatement context=connection.prepareStatement("SELECT set_config('numou.tenant_id',?,true)")){
    context.setString(1,tenant.value().toString());context.execute();
   }
   try(PreparedStatement run=connection.prepareStatement("""
    INSERT INTO developer_api_artifact_reconciliation_runs
      (run_id,provider_tenant_id,scan_mode,state,actor_reference,correlation_id)
    VALUES(?,?, 'STORAGE_TO_REGISTRY','RUNNING','provider-admin','trace-reconciliation')
    """)){
    run.setObject(1,runId);run.setObject(2,tenant.value());assertThat(run.executeUpdate()).isEqualTo(1);
   }
   try(PreparedStatement finding=connection.prepareStatement("""
    INSERT INTO developer_api_artifact_reconciliation_findings
      (finding_id,provider_tenant_id,finding_key,finding_type,artifact_reference,
       observed_sha256,observed_content_length,first_seen_at,last_seen_at)
    VALUES(?,?,?,'UNREGISTERED_OBJECT','s3://api-catalog/orders/1.0.0/a.openapi',?,?,now(),now())
    """)){
    finding.setObject(1,findingId);finding.setObject(2,tenant.value());finding.setString(3,findingKey);
    finding.setString(4,"b".repeat(64));finding.setLong(5,512);assertThat(finding.executeUpdate()).isEqualTo(1);
   }
   try(PreparedStatement observation=connection.prepareStatement("""
    INSERT INTO developer_api_artifact_reconciliation_observations
      (observation_id,provider_tenant_id,finding_id,run_id,observed_sha256,observed_content_length,observed_at)
    VALUES(?,?,?,?,?,?,now())
    """)){
    observation.setObject(1,observationId);observation.setObject(2,tenant.value());
    observation.setObject(3,findingId);observation.setObject(4,runId);
    observation.setString(5,"b".repeat(64));observation.setLong(6,512);
    assertThat(observation.executeUpdate()).isEqualTo(1);
   }
   try(PreparedStatement update=connection.prepareStatement("""
    UPDATE developer_api_artifact_reconciliation_runs
       SET pages_inspected=1,objects_inspected=1,revision=revision+1
     WHERE provider_tenant_id=? AND run_id=?
    """)){
    update.setObject(1,tenant.value());update.setObject(2,runId);assertThat(update.executeUpdate()).isEqualTo(1);
   }
   try(PreparedStatement acknowledge=connection.prepareStatement("""
    UPDATE developer_api_artifact_reconciliation_findings
       SET resolution_state='ACKNOWLEDGED',acknowledged_actor='provider-admin',
           acknowledgement_reason='Investigating unexpected upload',acknowledged_at=now()
     WHERE provider_tenant_id=? AND finding_id=?
    """)){
    acknowledge.setObject(1,tenant.value());acknowledge.setObject(2,findingId);
    assertThat(acknowledge.executeUpdate()).isEqualTo(1);
   }
   connection.commit();
  }
  try(Connection connection=runtime.getConnection()){
   connection.setAutoCommit(false);
   try(PreparedStatement context=connection.prepareStatement("SELECT set_config('numou.tenant_id',?,true)")){
    context.setString(1,tenant.value().toString());context.execute();
   }
   assertThatThrownBy(()->{
    try(PreparedStatement update=connection.prepareStatement("""
     UPDATE developer_api_artifact_reconciliation_observations SET observed_content_length=999
     WHERE provider_tenant_id=? AND observation_id=?
     """)){
     update.setObject(1,tenant.value());update.setObject(2,observationId);update.executeUpdate();
    }
   }).isInstanceOf(SQLException.class).hasMessageContaining("append-only");
   connection.rollback();
  }
  TenantId other=TenantId.generate();
  try(Connection connection=runtime.getConnection()){
   connection.setAutoCommit(false);
   try(PreparedStatement context=connection.prepareStatement("SELECT set_config('numou.tenant_id',?,true)")){
    context.setString(1,other.value().toString());context.execute();
   }
   try(PreparedStatement query=connection.prepareStatement(
     "SELECT count(*) FROM developer_api_artifact_reconciliation_runs WHERE provider_tenant_id=?")){
    query.setObject(1,tenant.value());
    try(ResultSet rows=query.executeQuery()){assertThat(rows.next()).isTrue();assertThat(rows.getLong(1)).isZero();}
   }
   connection.commit();
  }
 }


 @Test void reconciliationWorkerLeaseFencesStaleWorkersAndSupportsRecovery(){
  TenantId tenant=TenantId.generate();UUID runId=UUID.randomUUID();Instant now=Instant.now();
  var ledger=new PostgresArtifactReconciliationLedger(transactions);
  ledger.start(tenant,new tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.RunStart(
    runId,tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.ScanMode.STORAGE_TO_REGISTRY,
    "scheduler","lease-test",now)).await().indefinitely();
  UUID firstToken=UUID.randomUUID();
  var first=ledger.claimLease(tenant,runId,"worker-a",firstToken,now,now.plusSeconds(30)).await().indefinitely();
  assertThat(first.fencingToken()).isEqualTo(firstToken);
  assertThatThrownBy(()->ledger.claimLease(tenant,runId,"worker-b",UUID.randomUUID(),
    now.plusSeconds(1),now.plusSeconds(31)).await().indefinitely())
    .isInstanceOf(PostgresApiProductRepository.OptimisticLockException.class);
  var page1=new tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.PageCommit(
    runId,2,tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.PageSource.STORAGE,
    "lease-page-1",null,"cursor-1",false,0,List.of(),now.plusSeconds(2));
  assertThatThrownBy(()->ledger.commitPage(tenant,page1).await().indefinitely())
    .isInstanceOf(PostgresApiProductRepository.OptimisticLockException.class);
  assertThat(ledger.commitPage(tenant,firstToken,page1).await().indefinitely()).isEqualTo(3L);
  var renewed=ledger.renewLease(tenant,runId,firstToken,now.plusSeconds(3),now.plusSeconds(60))
    .await().indefinitely();
  assertThat(renewed.expiresAt()).isCloseTo(now.plusSeconds(60), within(2, ChronoUnit.MICROS));
  assertThat(renewed.revision()).isEqualTo(4L);
  ledger.releaseLease(tenant,runId,firstToken,now.plusSeconds(4)).await().indefinitely();
  UUID secondToken=UUID.randomUUID();
  ledger.claimLease(tenant,runId,"worker-b",secondToken,now.plusSeconds(5),now.plusSeconds(45))
    .await().indefinitely();
  var page2=new tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.PageCommit(
    runId,6,tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.PageSource.STORAGE,
    "lease-page-2","cursor-1","cursor-2",false,0,List.of(),now.plusSeconds(6));
  assertThatThrownBy(()->ledger.commitPage(tenant,firstToken,page2).await().indefinitely())
    .isInstanceOf(PostgresApiProductRepository.OptimisticLockException.class);
  assertThat(ledger.commitPage(tenant,secondToken,page2).await().indefinitely()).isEqualTo(7L);
  assertThatThrownBy(()->ledger.renewLease(tenant,runId,firstToken,now.plusSeconds(7),now.plusSeconds(70))
    .await().indefinitely()).isInstanceOf(PostgresApiProductRepository.OptimisticLockException.class);
  assertThatThrownBy(()->ledger.finish(tenant,runId,7,
    tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.RunState.CANCELLED,
    null,now.plusSeconds(8)).await().indefinitely())
    .isInstanceOf(PostgresApiProductRepository.OptimisticLockException.class);
  ledger.finish(tenant,runId,7,
    tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.RunState.CANCELLED,
    null,now.plusSeconds(8),secondToken).await().indefinitely();
 }

 @Test void reconciliationPageCommitAtomicallyPersistsEvidenceAndAdvancesCursor(){
  TenantId tenant=TenantId.generate();UUID runId=UUID.randomUUID();Instant observedAt=Instant.now();
  var ledger=new PostgresArtifactReconciliationLedger(transactions);
  ledger.start(tenant,new tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.RunStart(
    runId,tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.ScanMode.STORAGE_TO_REGISTRY,
    "provider-admin","trace-m5l-c",observedAt)).await().indefinitely();
  var finding=new tech.kayys.numou.developer.apicatalog.application.reconciliation.ArtifactReconciliationFinding(
    "c".repeat(64),
    tech.kayys.numou.developer.apicatalog.application.reconciliation.ArtifactReconciliationFinding.FindingType.UNREGISTERED_OBJECT,
    null,null,"rustfs://api-specs/orders/unregistered.yaml",null,"d".repeat(64),
    null,256L,"application/yaml",observedAt);
  var page=new tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.PageCommit(
    runId,1,tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.PageSource.STORAGE,
    "storage-page-0001",null,"opaque-cursor-2",false,1,List.of(finding),observedAt);
  assertThat(ledger.commitPage(tenant,page).await().indefinitely()).isEqualTo(2L);
  assertThat(ledger.commitPage(tenant,page).await().indefinitely()).isEqualTo(2L);
  var snapshot=ledger.find(tenant,runId).await().indefinitely();
  assertThat(snapshot.revision()).isEqualTo(2L);
  assertThat(snapshot.storageCursor()).isEqualTo("opaque-cursor-2");
  assertThat(snapshot.storageComplete()).isFalse();
  var runPage=ledger.listRuns(tenant,0,10).await().indefinitely();
  assertThat(runPage.total()).isEqualTo(1);
  assertThat(runPage.items()).extracting(
    tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.RunSnapshot::runId)
    .containsExactly(runId);
  var findingPage=ledger.listFindings(tenant,runId,"OPEN",0,10).await().indefinitely();
  assertThat(findingPage.total()).isEqualTo(1);
  assertThat(findingPage.items()).hasSize(1);
  UUID findingId=findingPage.items().get(0).findingId();
  ledger.updateFindingDisposition(tenant,findingId,
    tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.FindingDisposition.ACKNOWLEDGED,
    "provider-admin","Reviewed storage inventory evidence",observedAt.plusMillis(10)).await().indefinitely();
  var acknowledged=ledger.listFindings(tenant,runId,"ACKNOWLEDGED",0,10).await().indefinitely();
  assertThat(acknowledged.total()).isEqualTo(1);
  assertThat(acknowledged.items().get(0).acknowledgedActor()).isEqualTo("provider-admin");
  assertThat(ledger.listRuns(TenantId.generate(),0,10).await().indefinitely().total()).isZero();
  assertThatThrownBy(() -> ledger.updateFindingDisposition(tenant,findingId,
    tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.FindingDisposition.ACKNOWLEDGED,
    "provider-admin","Duplicate acknowledgement",observedAt.plusMillis(20)).await().indefinitely())
    .isInstanceOf(PostgresApiProductRepository.OptimisticLockException.class);
  var changedPayload=new tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.PageCommit(
    runId,2,tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.PageSource.STORAGE,
    "storage-page-0001",null,"different-cursor",false,1,List.of(),observedAt);
  assertThatThrownBy(()->ledger.commitPage(tenant,changedPayload).await().indefinitely())
    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("different page evidence");
  try(Connection connection=runtime.getConnection()){
   connection.setAutoCommit(false);
   try(PreparedStatement context=connection.prepareStatement("SELECT set_config('numou.tenant_id',?,true)")){
    context.setString(1,tenant.value().toString());context.execute();
   }
   try(PreparedStatement query=connection.prepareStatement("""
    SELECT r.revision,r.pages_inspected,r.objects_inspected,r.continuation_cursor,
           r.registry_cursor,r.storage_cursor,r.registry_complete,r.storage_complete,
           (SELECT count(*) FROM developer_api_artifact_reconciliation_page_receipts p
             WHERE p.provider_tenant_id=r.provider_tenant_id AND p.run_id=r.run_id) AS receipts,
           f.observation_count,
           (SELECT count(*) FROM developer_api_artifact_reconciliation_observations o
             WHERE o.provider_tenant_id=f.provider_tenant_id AND o.finding_id=f.finding_id) AS observations
      FROM developer_api_artifact_reconciliation_runs r
      JOIN developer_api_artifact_reconciliation_findings f
        ON f.provider_tenant_id=r.provider_tenant_id
     WHERE r.provider_tenant_id=? AND r.run_id=? AND f.finding_key=?
    """)){
    query.setObject(1,tenant.value());query.setObject(2,runId);query.setString(3,"c".repeat(64));
    try(ResultSet rows=query.executeQuery()){
     assertThat(rows.next()).isTrue();assertThat(rows.getLong("revision")).isEqualTo(2);
     assertThat(rows.getLong("pages_inspected")).isEqualTo(1);assertThat(rows.getLong("objects_inspected")).isEqualTo(1);
     assertThat(rows.getString("continuation_cursor")).isEqualTo("opaque-cursor-2");
     assertThat(rows.getString("registry_cursor")).isNull();
     assertThat(rows.getString("storage_cursor")).isEqualTo("opaque-cursor-2");
     assertThat(rows.getBoolean("registry_complete")).isFalse();
     assertThat(rows.getBoolean("storage_complete")).isFalse();
     assertThat(rows.getLong("receipts")).isEqualTo(1);
     assertThat(rows.getLong("observation_count")).isEqualTo(1);assertThat(rows.getLong("observations")).isEqualTo(1);
    }
   }
   connection.commit();
  }catch(SQLException failure){throw new IllegalStateException(failure);}
  ledger.finish(tenant,runId,2,
    tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.RunState.COMPLETED,
    null,observedAt.plusSeconds(1)).await().indefinitely();
  assertThatThrownBy(()->ledger.commitPage(tenant,new tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.PageCommit(
    runId,3,tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.PageSource.STORAGE,
    "storage-page-after-terminal","opaque-cursor-2","terminal-cursor",false,0,List.of(),observedAt.plusSeconds(2))).await().indefinitely())
    .isInstanceOf(PostgresApiProductRepository.OptimisticLockException.class);
 }

 @Test void roundTripsProductVersionsAndScopesWithoutEmittingCreationEventOnLoad(){
  TenantId tenant=TenantId.generate();ApiProduct product=product(tenant,"orders");
  repository.save(tenant,product,0).await().indefinitely();
  var loaded=repository.findById(tenant,product.id()).await().indefinitely().orElseThrow();
  assertThat(loaded.revision()).isEqualTo(1);
  assertThat(loaded.pullDomainEvents()).isEmpty();
  loaded.addVersion(version("1.0.0"),NOW.plusSeconds(1));
  repository.save(tenant,loaded,1).await().indefinitely();
  assertThat(artifactState(tenant,product.id().value(),"1.0.0")).isEqualTo("REGISTERED");
  var withVersion=repository.findById(tenant,product.id()).await().indefinitely().orElseThrow();
  assertThat(withVersion.versions()).containsKey("1.0.0");
  assertThat(withVersion.versions().get("1.0.0").scopes()).containsKey("orders.read");
  withVersion.publishVersion("1.0.0",NOW.plusSeconds(2));
  repository.save(tenant,withVersion,2).await().indefinitely();
  var published=repository.findById(tenant,product.id()).await().indefinitely().orElseThrow();
  assertThat(published.status()).isEqualTo(ApiProductStatus.ACTIVE);
  assertThat(published.versions().get("1.0.0").status()).isEqualTo(ApiVersionStatus.PUBLISHED);
  assertThat(artifactState(tenant,product.id().value(),"1.0.0")).isEqualTo("PUBLISHED");
  assertPublishedArtifactCannotBeScheduledForDeletion(tenant,product.id().value(),"1.0.0");
 }

 @Test void enforcesTenantIsolationAndTenantScopedSlugUniqueness(){
  TenantId tenantA=TenantId.generate(),tenantB=TenantId.generate();
  ApiProduct a=product(tenantA,"shared");ApiProduct b=product(tenantB,"shared");
  repository.save(tenantA,a,0).await().indefinitely();repository.save(tenantB,b,0).await().indefinitely();
  var bySlug=repository.findBySlug(tenantA,"shared").await().indefinitely().orElseThrow();
  assertThat(bySlug.id()).isEqualTo(a.id());
  assertThat(repository.findById(tenantA,b.id()).await().indefinitely()).isEmpty();
  assertThat(repository.findAll(tenantA,tech.kayys.numou.foundation.application.page.PageRequest.first(10)).await().indefinitely().content())
    .extracting(ApiProduct::slug).containsExactly("shared");
  ApiProduct duplicate=product(tenantA,"shared");
  assertThatThrownBy(()->repository.save(tenantA,duplicate,0).await().indefinitely()).isInstanceOf(RuntimeException.class);
 }

 @Test void rejectsStaleRevisionWithoutOverwritingAggregate(){
  TenantId tenant=TenantId.generate();ApiProduct product=product(tenant,"stale");
  repository.save(tenant,product,0).await().indefinitely();
  var first=repository.findById(tenant,product.id()).await().indefinitely().orElseThrow();
  var stale=repository.findById(tenant,product.id()).await().indefinitely().orElseThrow();
  first.addVersion(version("1.0.0"),NOW.plusSeconds(1));repository.save(tenant,first,1).await().indefinitely();
  stale.addVersion(version("2.0.0"),NOW.plusSeconds(2));
  assertThatThrownBy(()->repository.save(tenant,stale,1).await().indefinitely())
    .isInstanceOf(PostgresApiProductRepository.OptimisticLockException.class);
  assertThat(repository.findById(tenant,product.id()).await().indefinitely().orElseThrow().versions()).containsKey("1.0.0");
 }


 @Test void claimsOnlyExpiredAbandonedArtifactsAndTombstonesAfterIdempotentDeletion(){
  TenantId tenant=TenantId.generate();ApiProduct product=product(tenant,"cleanup-ready");
  repository.save(tenant,product,0).await().indefinitely();
  var aggregate=repository.findById(tenant,product.id()).await().indefinitely().orElseThrow();
  aggregate.addVersion(version("1.0.0"),NOW.plusSeconds(1));
  repository.save(tenant,aggregate,1).await().indefinitely();
  Instant cleanupNow=Instant.now();
  markArtifactAbandoned(tenant,product.id().value(),"1.0.0",cleanupNow.minusSeconds(60));

  var cleanup=new PostgresApiArtifactCleanupRepository(transactions);
  var leases=cleanup.claimDue(tenant,"cleanup-worker:unique-token",cleanupNow,cleanupNow.plusSeconds(90),10,5).await().indefinitely();
  assertThat(leases).hasSize(1);
  assertThat(leases.get(0).artifactReference()).isEqualTo("rustfs://api-specs/orders.yaml");
  assertThat(cleanup.isLeaseCurrent(tenant,leases.get(0),"cleanup-worker:unique-token",cleanupNow,5).await().indefinitely()).isTrue();
  assertThat(auditActions(tenant,product.id().value(),"1.0.0")).containsExactly("CLEANUP_CLAIMED");
  assertThat(auditActions(TenantId.generate(),product.id().value(),"1.0.0")).isEmpty();
  assertAuditRowsAreImmutable(tenant,product.id().value(),"1.0.0");
  var claimedSnapshot=cleanup.snapshot(tenant,cleanupNow,5).await().indefinitely();
  assertThat(claimedSnapshot.leased()).isEqualTo(1);
  assertThat(claimedSnapshot.eligible()).isZero();

  cleanup.markDeleted(tenant,leases.get(0),"cleanup-worker:unique-token",cleanupNow.plusSeconds(1)).await().indefinitely();
  assertThat(artifactState(tenant,product.id().value(),"1.0.0")).isEqualTo("DELETED");
  assertThat(auditActions(tenant,product.id().value(),"1.0.0"))
    .containsExactly("CLEANUP_CLAIMED","CLEANUP_DELETED");
  var deletedSnapshot=cleanup.snapshot(tenant,cleanupNow.plusSeconds(2),5).await().indefinitely();
  assertThat(deletedSnapshot.tombstones()).isEqualTo(1);
  assertThat(deletedSnapshot.leased()).isZero();
  assertThat(cleanup.claimDue(tenant,"another-worker",cleanupNow.plusSeconds(2),cleanupNow.plusSeconds(92),10,5)
    .await().indefinitely()).isEmpty();
 }

 @Test void legalHoldIsAuditedAndPreventsCleanupClaims(){
  TenantId tenant=TenantId.generate();ApiProduct product=product(tenant,"legal-hold");
  repository.save(tenant,product,0).await().indefinitely();
  var aggregate=repository.findById(tenant,product.id()).await().indefinitely().orElseThrow();
  aggregate.addVersion(version("1.0.0"),NOW.plusSeconds(1));
  repository.save(tenant,aggregate,1).await().indefinitely();
  Instant now=Instant.now();markArtifactAbandoned(tenant,product.id().value(),"1.0.0",now.minusSeconds(60));
  var governance=new PostgresApiArtifactGovernanceRepository(transactions);
  assertThat(governance.setLegalHold(tenant,product.id().value().toString(),"1.0.0",true,
    "provider-admin","Regulatory investigation",now).await().indefinitely()).isTrue();
  assertThat(artifactLegalHold(tenant,product.id().value(),"1.0.0")).isTrue();
  var governanceView=governance.find(tenant,product.id().value().toString(),"1.0.0")
    .await().indefinitely().orElseThrow();
  assertThat(governanceView.legalHold()).isTrue();
  assertThat(governanceView.lifecycleState()).isEqualTo("ABANDONED");
  assertThat(new PostgresApiArtifactCleanupRepository(transactions)
    .claimDue(tenant,"cleanup-worker",now.plusSeconds(1),now.plusSeconds(91),10,5)
    .await().indefinitely()).isEmpty();
  assertThat(auditActions(tenant,product.id().value(),"1.0.0"))
    .containsExactly("LEGAL_HOLD_APPLIED");
  assertThat(governance.setLegalHold(tenant,product.id().value().toString(),"1.0.0",true,
    "provider-admin","Repeated apply is idempotent",now.plusMillis(500)).await().indefinitely()).isFalse();
  assertThat(auditActions(tenant,product.id().value(),"1.0.0"))
    .containsExactly("LEGAL_HOLD_APPLIED");

  assertThat(governance.setLegalHold(tenant,product.id().value().toString(),"1.0.0",false,
    "provider-admin","Investigation closed",now.plusSeconds(2)).await().indefinitely()).isTrue();
  assertThat(artifactLegalHold(tenant,product.id().value(),"1.0.0")).isFalse();
  assertThat(auditActions(tenant,product.id().value(),"1.0.0"))
    .containsExactly("LEGAL_HOLD_APPLIED","LEGAL_HOLD_RELEASED");
 }

 @Test void retentionCanOnlyBeExtendedAndDelaysCleanup(){
  TenantId tenant=TenantId.generate();ApiProduct product=product(tenant,"retention-extend");
  repository.save(tenant,product,0).await().indefinitely();
  var aggregate=repository.findById(tenant,product.id()).await().indefinitely().orElseThrow();
  aggregate.addVersion(version("1.0.0"),NOW.plusSeconds(1));
  repository.save(tenant,aggregate,1).await().indefinitely();
  Instant now=Instant.now();markArtifactAbandoned(tenant,product.id().value(),"1.0.0",now.minusSeconds(60));
  var governance=new PostgresApiArtifactGovernanceRepository(transactions);
  Instant extendedUntil=now.plus(Duration.ofDays(30)).truncatedTo(ChronoUnit.MICROS);
  assertThat(governance.extendRetention(tenant,product.id().value().toString(),"1.0.0",extendedUntil,
    "provider-admin","Customer contract retention",now).await().indefinitely()).isTrue();
  assertThat(governance.extendRetention(tenant,product.id().value().toString(),"1.0.0",extendedUntil,
    "provider-admin","Repeated extension is idempotent",now.plusMillis(500)).await().indefinitely()).isFalse();
  assertThat(artifactRetentionUntil(tenant,product.id().value(),"1.0.0")).isEqualTo(extendedUntil);
  var governanceView=governance.find(tenant,product.id().value().toString(),"1.0.0")
    .await().indefinitely().orElseThrow();
  assertThat(governanceView.retentionUntil()).isEqualTo(extendedUntil);
  assertThat(governanceView.legalHold()).isFalse();
  assertThat(new PostgresApiArtifactCleanupRepository(transactions)
    .claimDue(tenant,"cleanup-worker",now.plusSeconds(1),now.plusSeconds(91),10,5)
    .await().indefinitely()).isEmpty();
  assertThatThrownBy(()->governance.extendRetention(tenant,product.id().value().toString(),"1.0.0",
    now.plus(Duration.ofDays(7)),"provider-admin","Attempt to shorten",now.plusSeconds(2))
    .await().indefinitely()).isInstanceOf(IllegalArgumentException.class)
    .hasMessageContaining("cannot be shortened");
  assertThat(auditActions(tenant,product.id().value(),"1.0.0"))
    .containsExactly("RETENTION_EXTENDED");
 }

 @Test void legalHoldCannotRaceAnActiveCleanupLeaseButCancelsAnExpiredLease(){
  TenantId tenant=TenantId.generate();ApiProduct product=product(tenant,"legal-hold-pending");
  repository.save(tenant,product,0).await().indefinitely();
  var aggregate=repository.findById(tenant,product.id()).await().indefinitely().orElseThrow();
  aggregate.addVersion(version("1.0.0"),NOW.plusSeconds(1));
  repository.save(tenant,aggregate,1).await().indefinitely();
  Instant now=Instant.now();markArtifactAbandoned(tenant,product.id().value(),"1.0.0",now.minusSeconds(60));
  var cleanup=new PostgresApiArtifactCleanupRepository(transactions);
  var lease=cleanup.claimDue(tenant,"cleanup-worker:governance",now,now.plusSeconds(5),1,5)
    .await().indefinitely().get(0);
  var governance=new PostgresApiArtifactGovernanceRepository(transactions);
  assertThatThrownBy(()->governance.setLegalHold(tenant,product.id().value().toString(),"1.0.0",true,
    "provider-admin","Preserve evidence",now.plusSeconds(1)).await().indefinitely())
    .hasMessageContaining("active lease");
  assertThat(governance.setLegalHold(tenant,product.id().value().toString(),"1.0.0",true,
    "provider-admin","Preserve evidence",now.plusSeconds(36)).await().indefinitely()).isTrue();
  assertThat(artifactState(tenant,product.id().value(),"1.0.0")).isEqualTo("ABANDONED");
  assertThat(artifactLegalHold(tenant,product.id().value(),"1.0.0")).isTrue();
  assertThat(cleanup.isLeaseCurrent(tenant,lease,"cleanup-worker:governance",now.plusSeconds(36),5)
    .await().indefinitely()).isFalse();
 }

 @Test void expiredCleanupLeaseCannotRecordFailureOrOverwriteAudit(){
  TenantId tenant=TenantId.generate();ApiProduct product=product(tenant,"cleanup-expired-lease");
  repository.save(tenant,product,0).await().indefinitely();
  var aggregate=repository.findById(tenant,product.id()).await().indefinitely().orElseThrow();
  aggregate.addVersion(version("1.0.0"),NOW.plusSeconds(1));
  repository.save(tenant,aggregate,1).await().indefinitely();
  Instant cleanupNow=Instant.now();
  markArtifactAbandoned(tenant,product.id().value(),"1.0.0",cleanupNow.minusSeconds(60));

  var cleanup=new PostgresApiArtifactCleanupRepository(transactions);
  var lease=cleanup.claimDue(tenant,"cleanup-worker:short-lease",cleanupNow,
    cleanupNow.plusSeconds(1),1,5).await().indefinitely().get(0);
  cleanup.recordFailure(tenant,lease,"cleanup-worker:short-lease","LateStorageFailure",
    cleanupNow.plusSeconds(2),cleanupNow.plusSeconds(7),5).await().indefinitely();

  assertThat(cleanup.isLeaseCurrent(tenant,lease,"cleanup-worker:short-lease",
    cleanupNow.plusSeconds(2),5).await().indefinitely()).isFalse();
  assertThat(artifactState(tenant,product.id().value(),"1.0.0")).isEqualTo("DELETE_PENDING");
  assertThat(auditActions(tenant,product.id().value(),"1.0.0")).containsExactly("CLEANUP_CLAIMED");
 }

 @Test void cleanupFailureUsesBoundedAttemptsAndReleasesTheLease(){
  TenantId tenant=TenantId.generate();ApiProduct product=product(tenant,"cleanup-retry");
  repository.save(tenant,product,0).await().indefinitely();
  var aggregate=repository.findById(tenant,product.id()).await().indefinitely().orElseThrow();
  aggregate.addVersion(version("1.0.0"),NOW.plusSeconds(1));
  repository.save(tenant,aggregate,1).await().indefinitely();
  Instant cleanupNow=Instant.now();
  markArtifactAbandoned(tenant,product.id().value(),"1.0.0",cleanupNow.minusSeconds(60));

  var cleanup=new PostgresApiArtifactCleanupRepository(transactions);
  var lease=cleanup.claimDue(tenant,"cleanup-worker:retry-token",cleanupNow,cleanupNow.plusSeconds(90),1,1)
    .await().indefinitely().get(0);
  cleanup.recordFailure(tenant,lease,"cleanup-worker:retry-token","StorageUnavailable",
    cleanupNow.plusSeconds(1),cleanupNow.plusSeconds(5),1).await().indefinitely();

  assertThat(artifactState(tenant,product.id().value(),"1.0.0")).isEqualTo("ABANDONED");
  assertThat(auditActions(tenant,product.id().value(),"1.0.0"))
    .containsExactly("CLEANUP_CLAIMED","TERMINAL_FAILURE");
  assertThat(cleanup.snapshot(tenant,cleanupNow.plusSeconds(10),1).await().indefinitely()
    .terminalFailures()).isEqualTo(1);
  try(Connection connection=runtime.getConnection()){
   try(PreparedStatement context=connection.prepareStatement("SELECT set_config('numou.tenant_id',?,false)")){
    context.setString(1,tenant.value().toString());context.execute();
   }
   try(PreparedStatement query=connection.prepareStatement("""
    SELECT cleanup_attempts,cleanup_last_error_code,cleanup_lease_owner
    FROM developer_api_artifacts WHERE provider_tenant_id=? AND product_id=? AND api_version=?
    """)){
    query.setObject(1,tenant.value());query.setObject(2,product.id().value());query.setString(3,"1.0.0");
    try(ResultSet rows=query.executeQuery()){
     assertThat(rows.next()).isTrue();assertThat(rows.getInt(1)).isEqualTo(1);
     assertThat(rows.getString(2)).isEqualTo("StorageUnavailable");assertThat(rows.getString(3)).isNull();
    }
   }
  }catch(SQLException failure){throw new IllegalStateException(failure);}
  assertThat(cleanup.claimDue(tenant,"cleanup-worker:retry-token-2",cleanupNow.plusSeconds(10),
    cleanupNow.plusSeconds(100),1,1).await().indefinitely()).isEmpty();
 }


 @Test void registryInventoryUsesTenantScopedKeysetPaginationAndMembership(){
  TenantId tenant=TenantId.generate(),otherTenant=TenantId.generate();
  String refA="rustfs://api-specs/catalog/a.openapi";
  String refB="rustfs://api-specs/catalog/b.openapi";
  String refC="rustfs://api-specs/catalog/c.openapi";
  String otherRef="rustfs://api-specs/catalog/other.openapi";
  saveArtifact(tenant,"registry-a",refA,"1".repeat(64));
  saveArtifact(tenant,"registry-b",refB,"2".repeat(64));
  saveArtifact(tenant,"registry-c",refC,"3".repeat(64));
  saveArtifact(otherTenant,"registry-other",otherRef,"4".repeat(64));

  var first=registryInventory.inventory(tenant,2,null).await().indefinitely();
  assertThat(first.artifacts()).extracting(tech.kayys.numou.developer.apicatalog.application.reconciliation.RegistryArtifactEntry::artifactReference)
    .containsExactly(refA,refB);
  assertThat(first.artifacts().getFirst().contentLength()).isNull();
  assertThat(first.continuationCursor()).isNotBlank();

  var second=registryInventory.inventory(tenant,2,first.continuationCursor()).await().indefinitely();
  assertThat(second.artifacts()).extracting(tech.kayys.numou.developer.apicatalog.application.reconciliation.RegistryArtifactEntry::artifactReference)
    .containsExactly(refC);
  assertThat(second.continuationCursor()).isNull();

  var membership=registryInventory.findRegisteredReferences(tenant,List.of(refA,refB,refC,otherRef))
    .await().indefinitely();
  assertThat(membership).containsExactlyInAnyOrder(refA,refB,refC);
  assertThat(registryInventory.findRegisteredReferences(otherTenant,List.of(refA,otherRef))
    .await().indefinitely()).containsExactly(otherRef);
 }

 @Test void registryInventoryRejectsInvalidCursorAndOversizedMembership(){
  TenantId tenant=TenantId.generate();
  assertThatThrownBy(()->registryInventory.inventory(tenant,10,"not a cursor").await().indefinitely())
    .isInstanceOf(IllegalArgumentException.class);
  List<String> tooMany=java.util.stream.IntStream.range(0,1001).mapToObj(i->"ref-"+i).toList();
  assertThatThrownBy(()->registryInventory.findRegisteredReferences(tenant,tooMany).await().indefinitely())
    .isInstanceOf(IllegalArgumentException.class);
 }

 private void saveArtifact(TenantId tenant,String slug,String reference,String digest){
  ApiProduct product=product(tenant,slug);
  repository.save(tenant,product,0).await().indefinitely();
  var aggregate=repository.findById(tenant,product.id()).await().indefinitely().orElseThrow();
  aggregate.addVersion(ApiVersion.draft("1.0.0",new ApiSpecification("3.1",reference,digest),
    Set.of(new ApiScope("catalog.read","Read catalog"))),NOW.plusSeconds(1));
  repository.save(tenant,aggregate,1).await().indefinitely();
 }

 private void markArtifactAbandoned(TenantId tenant,UUID productId,String version,Instant retentionUntil){
  try(Connection connection=runtime.getConnection()){
   connection.setAutoCommit(false);
   try(PreparedStatement context=connection.prepareStatement("SELECT set_config('numou.tenant_id',?,true)")){
    context.setString(1,tenant.value().toString());context.execute();
   }
   try(PreparedStatement update=connection.prepareStatement("""
    UPDATE developer_api_artifacts SET lifecycle_state='ABANDONED',retention_until=?,next_cleanup_at=?
    WHERE provider_tenant_id=? AND product_id=? AND api_version=?
    """)){
    update.setTimestamp(1,Timestamp.from(retentionUntil));update.setTimestamp(2,Timestamp.from(retentionUntil));
    update.setObject(3,tenant.value());update.setObject(4,productId);update.setString(5,version);
    assertThat(update.executeUpdate()).isEqualTo(1);
   }
   connection.commit();
  }catch(SQLException failure){throw new IllegalStateException(failure);}
 }

 @Test void commitsCatalogStateAndOutboxEventAtomically(){
  TenantId tenant=TenantId.generate();
  var context=new ExecutionContext(tenant,null,null,ActorId.of("developer-user"),"trace-api-catalog",null,NOW,null,null,null);
  var publisher=new PostgresApiCatalogEventPublisher(transactions,()->context,new ObjectMapper().registerModule(new JavaTimeModule()));
  ApiProduct committed=product(tenant,"atomic-commit");var committedEvents=committed.pullDomainEvents();
  transactions.execute(()->repository.save(tenant,committed,0).chain(()->publisher.publish(committedEvents))).await().indefinitely();
  assertThat(repository.findById(tenant,committed.id()).await().indefinitely()).isPresent();
  assertThat(outboxCount(tenant)).isEqualTo(1);

  ApiProduct rolledBack=product(tenant,"atomic-rollback");var rollbackEvents=rolledBack.pullDomainEvents();
  assertThatThrownBy(()->transactions.execute(()->repository.save(tenant,rolledBack,0)
    .chain(()->publisher.publish(rollbackEvents))
    .chain(()->Uni.createFrom().<Void>failure(new IllegalStateException("force rollback")))).await().indefinitely())
    .hasMessageContaining("force rollback");
  assertThat(repository.findById(tenant,rolledBack.id()).await().indefinitely()).isEmpty();
  assertThat(outboxCount(tenant)).isEqualTo(1);
 }


 private void assertPublishedArtifactCannotBeScheduledForDeletion(TenantId tenant,UUID productId,String version){
  try(Connection c=runtime.getConnection()){
   c.setAutoCommit(false);
   try(PreparedStatement context=c.prepareStatement("SELECT set_config('numou.tenant_id',?,true)")){
    context.setString(1,tenant.value().toString());context.execute();
   }
   assertThatThrownBy(()->{
    try(PreparedStatement s=c.prepareStatement("""
     UPDATE developer_api_artifacts SET lifecycle_state='DELETE_PENDING'
     WHERE provider_tenant_id=? AND product_id=? AND api_version=?
     """)){
     s.setObject(1,tenant.value());s.setObject(2,productId);s.setString(3,version);s.executeUpdate();
    }
   }).isInstanceOf(SQLException.class).hasMessageContaining("Published API artifacts are protected");
   c.rollback();
  }catch(SQLException e){throw new IllegalStateException(e);}
 }
 private String artifactState(TenantId tenant,UUID productId,String version){
  try(Connection c=runtime.getConnection()){
   try(PreparedStatement context=c.prepareStatement("SELECT set_config('numou.tenant_id',?,false)")){
    context.setString(1,tenant.value().toString());context.execute();
   }
   try(PreparedStatement s=c.prepareStatement("""
    SELECT lifecycle_state FROM developer_api_artifacts
    WHERE provider_tenant_id=? AND product_id=? AND api_version=?
    """)){
    s.setObject(1,tenant.value());s.setObject(2,productId);s.setString(3,version);
    try(ResultSet rs=s.executeQuery()){if(!rs.next())throw new AssertionError("artifact lifecycle row missing");return rs.getString(1);}
   }
  }catch(SQLException e){throw new IllegalStateException(e);}
 }
 private boolean artifactLegalHold(TenantId tenant,UUID productId,String version){
  try(Connection c=runtime.getConnection()){
   try(PreparedStatement context=c.prepareStatement("SELECT set_config('numou.tenant_id',?,false)")){
    context.setString(1,tenant.value().toString());context.execute();
   }
   try(PreparedStatement s=c.prepareStatement("SELECT legal_hold FROM developer_api_artifacts WHERE provider_tenant_id=? AND product_id=? AND api_version=?")){
    s.setObject(1,tenant.value());s.setObject(2,productId);s.setString(3,version);
    try(ResultSet rs=s.executeQuery()){if(!rs.next())throw new IllegalStateException("artifact missing");return rs.getBoolean(1);}
   }
  }catch(SQLException e){throw new IllegalStateException(e);}
 }
 private Instant artifactRetentionUntil(TenantId tenant,UUID productId,String version){
  try(Connection c=runtime.getConnection()){
   try(PreparedStatement context=c.prepareStatement("SELECT set_config('numou.tenant_id',?,false)")){
    context.setString(1,tenant.value().toString());context.execute();
   }
   try(PreparedStatement s=c.prepareStatement("SELECT retention_until FROM developer_api_artifacts WHERE provider_tenant_id=? AND product_id=? AND api_version=?")){
    s.setObject(1,tenant.value());s.setObject(2,productId);s.setString(3,version);
    try(ResultSet rs=s.executeQuery()){if(!rs.next())throw new IllegalStateException("artifact missing");Timestamp ts=rs.getTimestamp(1);return ts==null?null:ts.toInstant();}
   }
  }catch(SQLException e){throw new IllegalStateException(e);}
 }
 private void assertAuditRowsAreImmutable(TenantId tenant,UUID productId,String version){
  try(Connection c=runtime.getConnection()){
   try(PreparedStatement context=c.prepareStatement("SELECT set_config('numou.tenant_id',?,false)")){
    context.setString(1,tenant.value().toString());context.execute();
   }
   assertThatThrownBy(()->{
    try(PreparedStatement s=c.prepareStatement("""
     UPDATE developer_api_artifact_cleanup_audit SET reason_code='tampered'
     WHERE provider_tenant_id=? AND product_id=? AND api_version=?
     """)){
     s.setObject(1,tenant.value());s.setObject(2,productId);s.setString(3,version);s.executeUpdate();
    }
   }).isInstanceOf(SQLException.class).hasMessageContaining("append-only");
  }catch(SQLException e){throw new IllegalStateException(e);}
 }
 private List<String> auditActions(TenantId tenant,UUID productId,String version){
  try(Connection c=runtime.getConnection()){
   try(PreparedStatement context=c.prepareStatement("SELECT set_config('numou.tenant_id',?,false)")){
    context.setString(1,tenant.value().toString());context.execute();
   }
   try(PreparedStatement s=c.prepareStatement("""
    SELECT action FROM developer_api_artifact_cleanup_audit
    WHERE provider_tenant_id=? AND product_id=? AND api_version=? ORDER BY occurred_at,audit_id
    """)){
    s.setObject(1,tenant.value());s.setObject(2,productId);s.setString(3,version);
    try(ResultSet rs=s.executeQuery()){List<String> actions=new ArrayList<>();while(rs.next())actions.add(rs.getString(1));return actions;}
   }
  }catch(SQLException e){throw new IllegalStateException(e);}
 }
 private long outboxCount(TenantId tenant){
  try(Connection c=runtime.getConnection();PreparedStatement s=c.prepareStatement("SELECT count(*) FROM platform_outbox WHERE tenant_id=?")){
   s.setObject(1,tenant.value());try(ResultSet rs=s.executeQuery()){rs.next();return rs.getLong(1);}
  }catch(SQLException e){throw new IllegalStateException(e);}
 }

 private static ApiProduct product(TenantId tenant,String slug){return ApiProduct.create(ApiProductId.newId(),tenant.value(),"API "+slug,slug,"test catalog",NOW);}
 private static ApiVersion version(String v){return ApiVersion.draft(v,new ApiSpecification("3.1","rustfs://api-specs/orders.yaml","a".repeat(64)),Set.of(new ApiScope("orders.read","Read orders")));}


 @Test void everyTenantOwnedApiCatalogTableEnforcesForcedRlsAndTenantContext() throws Exception {
  Map<String,List<String>> policies=new TreeMap<>();
  Map<String,Boolean> rlsEnabled=new TreeMap<>(),rlsForced=new TreeMap<>();
  String sql="""
   SELECT c.relname, c.relrowsecurity, c.relforcerowsecurity,
          p.policyname, p.qual, p.with_check
     FROM pg_class c
     JOIN pg_namespace n ON n.oid=c.relnamespace
     LEFT JOIN pg_policies p ON p.schemaname=n.nspname AND p.tablename=c.relname
    WHERE n.nspname='public' AND c.relkind='r'
      AND c.relname LIKE 'developer_api_%'
      AND EXISTS (
        SELECT 1 FROM pg_attribute a
         WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
           AND a.attname IN ('provider_tenant_id','tenant_id')
      )
    ORDER BY c.relname, p.policyname
   """;
  try(Connection connection=owner.getConnection();
      PreparedStatement statement=connection.prepareStatement(sql);
      ResultSet rows=statement.executeQuery()) {
   while(rows.next()) {
    String table=rows.getString("relname");
    rlsEnabled.put(table,rows.getBoolean("relrowsecurity"));
    rlsForced.put(table,rows.getBoolean("relforcerowsecurity"));
    String policy=rows.getString("policyname");
    if(policy!=null) {
     policies.computeIfAbsent(table,ignored->new ArrayList<>())
       .add(String.valueOf(rows.getString("qual"))+" "+String.valueOf(rows.getString("with_check")));
    }
   }
  }
  assertThat(rlsEnabled).as("tenant-owned API Catalog tables discovered from PostgreSQL")
    .isNotEmpty();
  for(String table:rlsEnabled.keySet()) {
   assertThat(rlsEnabled.get(table)).as(table+" must ENABLE ROW LEVEL SECURITY").isTrue();
   assertThat(rlsForced.get(table)).as(table+" must FORCE ROW LEVEL SECURITY").isTrue();
   assertThat(policies.getOrDefault(table,List.of()))
     .as(table+" must have a policy bound to trusted transaction tenant context")
     .isNotEmpty()
     .allSatisfy(policy->assertThat(policy).contains("numou.tenant_id"));
  }
 }

 private static final class RoleDataSource implements DataSource{
  private final DataSource delegate;RoleDataSource(DataSource d){delegate=d;}
  public Connection getConnection()throws SQLException{Connection c=delegate.getConnection();try(Statement s=c.createStatement()){s.execute("SET ROLE api_catalog_runtime");return c;}catch(SQLException e){c.close();throw e;}}
  public Connection getConnection(String u,String p)throws SQLException{return getConnection();}
  public PrintWriter getLogWriter()throws SQLException{return delegate.getLogWriter();}
  public void setLogWriter(PrintWriter w)throws SQLException{delegate.setLogWriter(w);}
  public void setLoginTimeout(int t)throws SQLException{delegate.setLoginTimeout(t);}
  public int getLoginTimeout()throws SQLException{return delegate.getLoginTimeout();}
  public Logger getParentLogger(){return Logger.getLogger("api-catalog-test");}
  public <T>T unwrap(Class<T> c)throws SQLException{return delegate.unwrap(c);}
  public boolean isWrapperFor(Class<?> c)throws SQLException{return delegate.isWrapperFor(c);}
 }
}
