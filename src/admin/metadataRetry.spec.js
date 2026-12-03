const { Kafka, KafkaJSNumberOfRetriesExceeded, logLevel } = require('../../index')
const Broker = require('../broker')
const { createErrorFromCode } = require('../protocol/error')

describe('Admin metadata retries', () => {
  const response = {
    brokers: [{ nodeId: 0, host: 'broker.invalid', port: 9092 }],
    controllerId: 0,
    topicMetadata: [],
  }

  let metadata
  let createTopics

  beforeEach(() => {
    jest.spyOn(Broker.prototype, 'connect').mockResolvedValue()
    jest.spyOn(Broker.prototype, 'isConnected').mockReturnValue(true)
    metadata = jest.spyOn(Broker.prototype, 'metadata').mockResolvedValue(response)
    createTopics = jest.spyOn(Broker.prototype, 'createTopics').mockResolvedValue({})
  })

  afterEach(() => {
    jest.restoreAllMocks()
  })

  const createTopic = (clientRetry, adminRetry) =>
    new Kafka({
      brokers: ['broker.invalid:9092'],
      logLevel: logLevel.NOTHING,
      retry: { initialRetryTime: 1, ...clientRetry },
      socketFactory: () => {
        throw new Error('The test must not create a socket')
      },
    })
      .admin({ retry: adminRetry })
      .createTopics({ topics: [{ topic: 'test-topic' }], waitForLeaders: false })

  it('creates a topic without retrying when metadata is already available', async () => {
    await expect(createTopic({ retries: 0 }, { retries: 2 })).resolves.toBe(true)
    expect(metadata).toHaveBeenCalledTimes(1)
    expect(createTopics).toHaveBeenCalledTimes(1)
  })

  it('uses the admin retry override to refresh metadata', async () => {
    metadata.mockRejectedValueOnce(createErrorFromCode(5))

    await expect(createTopic({ retries: 0 }, { retries: 2 })).resolves.toBe(true)
    expect(metadata).toHaveBeenCalledTimes(2)
    expect(createTopics).toHaveBeenCalledTimes(1)
  })

  it('honors an explicit zero retry override', async () => {
    metadata.mockRejectedValueOnce(createErrorFromCode(5))

    await expect(createTopic({ retries: 2 }, { retries: 0 })).rejects.toThrow(
      KafkaJSNumberOfRetriesExceeded
    )
    expect(metadata).toHaveBeenCalledTimes(1)
    expect(createTopics).not.toHaveBeenCalled()
  })

  it('inherits the client retry settings when admin omits them', async () => {
    metadata.mockRejectedValueOnce(createErrorFromCode(5))

    await expect(createTopic({ retries: 2 }, { factor: 0 })).resolves.toBe(true)
    expect(metadata).toHaveBeenCalledTimes(2)
    expect(createTopics).toHaveBeenCalledTimes(1)
  })
})
