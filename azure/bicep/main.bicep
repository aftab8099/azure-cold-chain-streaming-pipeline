// Cold-chain streaming infrastructure (cost-conscious defaults).
//
//   sensors -> Event Hubs -> Stream Analytics --+-> ADLS Gen2 gold
//                                               +-> Azure SQL alerts
//                          \-> Databricks Structured Streaming (optional,
//                              workspace reused from Project 2)
//
// Deploy:
//   az deployment group create -g <rg> -f main.bicep \
//     -p sqlAdminLogin=<login> sqlAdminPassword=<from-key-vault>
//
// NOTE: written carefully but not yet deployed live (see README honest
// limits). First deployment may need small fixes.

@description('Azure region for all resources')
param location string = resourceGroup().location

@description('Short prefix for resource names (lowercase, no spaces)')
param prefix string = 'coldchain'

@description('Azure SQL admin login (alert store)')
param sqlAdminLogin string

@description('Azure SQL admin password - pass from Key Vault, never commit')
@secure()
param sqlAdminPassword string

@description('Stream Analytics streaming units (1 SU is enough for this volume)')
param streamingUnits int = 1

var storageName = '${prefix}adls${uniqueString(resourceGroup().id)}'
var eventHubNamespaceName = '${prefix}-eh-${uniqueString(resourceGroup().id)}'
var keyVaultName = '${prefix}-kv-${uniqueString(resourceGroup().id)}'
var sqlServerName = '${prefix}-sql-${uniqueString(resourceGroup().id)}'

// Built-in role definition IDs
var storageBlobDataContributor = 'ba92f5b4-2d11-453d-a403-e96b0029c9fe'
var eventHubsDataReceiver = 'a638d3c7-ab3a-418d-83e6-5f17a39d4fde'

// ---------------------------------------------------------------- ADLS Gen2
resource storage 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: storageName
  location: location
  sku: { name: 'Standard_LRS' } // cheapest; use ZRS/GZRS in production
  kind: 'StorageV2'
  properties: {
    isHnsEnabled: true // hierarchical namespace = ADLS Gen2
    minimumTlsVersion: 'TLS1_2'
    allowBlobPublicAccess: false
  }
}

resource blobService 'Microsoft.Storage/storageAccounts/blobServices@2023-05-01' = {
  parent: storage
  name: 'default'
}

var containers = ['landing', 'bronze', 'silver', 'gold', 'quarantine', 'alerts']
resource containerResources 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = [
  for container in containers: {
    parent: blobService
    name: container
  }
]

// --------------------------------------------------------------- Event Hubs
resource eventHubNamespace 'Microsoft.EventHub/namespaces@2024-01-01' = {
  name: eventHubNamespaceName
  location: location
  sku: {
    name: 'Standard' // Basic has no consumer groups / capture; Standard does
    tier: 'Standard'
    capacity: 1 // 1 throughput unit; enable auto-inflate in production
  }
  properties: {
    isAutoInflateEnabled: false
    minimumTlsVersion: '1.2'
  }
}

resource eventHub 'Microsoft.EventHub/namespaces/eventhubs@2024-01-01' = {
  parent: eventHubNamespace
  name: 'cold-chain-events'
  properties: {
    // 4 partitions: ordering is per partition, and we partition by
    // truck_id, so each truck's readings stay ordered. 4 partitions let
    // up to 4 parallel readers (ASA / Spark) share the load, which is
    // plenty for tens of trucks at 1 reading/minute. Partition count can
    // only be increased later on Premium/Dedicated, so size it with
    // headroom but not excess (more partitions = more checkpoint state).
    partitionCount: 4
    messageRetentionInDays: 1 // replay window; raise to 7 if consumers may lag
    // Capture would archive raw events straight to ADLS (bronze) with no
    // code. Left disabled here to keep cost at zero for the demo; enable
    // in production for a no-code raw archive.
    captureDescription: {
      enabled: false
      encoding: 'Avro'
      intervalInSeconds: 300
      sizeLimitInBytes: 314572800
      destination: {
        name: 'EventHubArchive.AzureBlockBlob'
        properties: {
          storageAccountResourceId: storage.id
          blobContainer: 'bronze'
          archiveNameFormat: '{Namespace}/{EventHub}/{PartitionId}/{Year}/{Month}/{Day}/{Hour}/{Minute}/{Second}'
        }
      }
    }
  }
}

// One consumer group per reader, so Stream Analytics and Databricks each
// track their own offset and never steal each other's events.
resource consumerGroupAsa 'Microsoft.EventHub/namespaces/eventhubs/consumergroups@2024-01-01' = {
  parent: eventHub
  name: 'stream-analytics'
}

resource consumerGroupDatabricks 'Microsoft.EventHub/namespaces/eventhubs/consumergroups@2024-01-01' = {
  parent: eventHub
  name: 'databricks'
}

// ---------------------------------------------------------------- Key Vault
resource keyVault 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: keyVaultName
  location: location
  properties: {
    sku: { family: 'A', name: 'standard' }
    tenantId: subscription().tenantId
    enableRbacAuthorization: true
    enableSoftDelete: true
  }
}

// ------------------------------------------------- Azure SQL (alert store)
// Why Azure SQL and not Cosmos DB: alerts are low-volume, relational and
// queried with joins/aggregates for compliance reporting and Power BI.
// Cosmos would win for global scale / millisecond point reads, which this
// workload does not need; Basic tier SQL is far cheaper here.
resource sqlServer 'Microsoft.Sql/servers@2023-08-01-preview' = {
  name: sqlServerName
  location: location
  properties: {
    administratorLogin: sqlAdminLogin
    administratorLoginPassword: sqlAdminPassword
    minimalTlsVersion: '1.2'
  }
}

resource sqlDatabase 'Microsoft.Sql/servers/databases@2023-08-01-preview' = {
  parent: sqlServer
  name: 'cold_chain_alerts'
  location: location
  sku: { name: 'Basic', tier: 'Basic' } // 5 DTU, enough for alerts
  properties: {}
}

// ------------------------------------------------------- Stream Analytics
resource streamAnalytics 'Microsoft.StreamAnalytics/streamingjobs@2021-10-01' = {
  name: '${prefix}-asa'
  location: location
  identity: { type: 'SystemAssigned' }
  properties: {
    sku: { name: 'Standard' }
    compatibilityLevel: '1.2'
    // 5-minute watermark, matching the local simulation:
    eventsOutOfOrderPolicy: 'Adjust'
    eventsOutOfOrderMaxDelayInSeconds: 300
    eventsLateArrivalMaxDelayInSeconds: 300
    outputStartMode: 'JobStartTime'
    dataLocale: 'en-US'
    inputs: [
      {
        name: 'EventHubInput'
        properties: {
          type: 'Stream'
          datasource: {
            type: 'Microsoft.EventHub/EventHub'
            properties: {
              serviceBusNamespace: eventHubNamespaceName
              eventHubName: 'cold-chain-events'
              consumerGroupName: 'stream-analytics'
              authenticationMode: 'Msi' // managed identity, no keys in code
            }
          }
          serialization: {
            type: 'Json'
            properties: { encoding: 'UTF8' }
          }
        }
      }
    ]
    transformation: {
      name: 'ColdChainQuery'
      properties: {
        streamingUnits: streamingUnits
        query: loadTextContent('../stream_analytics/cold_chain_query.asaql')
      }
    }
    outputs: [
      {
        name: 'GoldOutput'
        properties: {
          datasource: {
            type: 'Microsoft.Storage/Blob'
            properties: {
              storageAccounts: [
                { accountName: storageName }
              ]
              container: 'gold'
              pathPattern: 'window-aggregates/{date}/{time}'
              dateFormat: 'yyyy-MM-dd'
              timeFormat: 'HH'
              authenticationMode: 'Msi'
            }
          }
          serialization: {
            type: 'Json'
            properties: { encoding: 'UTF8', format: 'LineSeparated' }
          }
        }
      }
      {
        name: 'AlertOutput'
        properties: {
          datasource: {
            type: 'Microsoft.Sql/Server/Database'
            properties: {
              server: sqlServerName
              database: 'cold_chain_alerts'
              table: 'temperature_alerts'
              authenticationMode: 'Msi'
            }
          }
        }
      }
    ]
  }
}

// ------------------------------------------- Managed identity permissions
resource asaStorageRole 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(storage.id, streamAnalytics.id, storageBlobDataContributor)
  scope: storage
  properties: {
    roleDefinitionId: subscriptionResourceId(
      'Microsoft.Authorization/roleDefinitions', storageBlobDataContributor)
    principalId: streamAnalytics.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource asaEventHubRole 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(eventHubNamespace.id, streamAnalytics.id, eventHubsDataReceiver)
  scope: eventHubNamespace
  properties: {
    roleDefinitionId: subscriptionResourceId(
      'Microsoft.Authorization/roleDefinitions', eventHubsDataReceiver)
    principalId: streamAnalytics.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

output storageAccountName string = storageName
output eventHubNamespace string = eventHubNamespaceName
output eventHubName string = 'cold-chain-events'
output streamAnalyticsJob string = streamAnalytics.name
output sqlServerName string = sqlServerName
output keyVaultName string = keyVaultName
