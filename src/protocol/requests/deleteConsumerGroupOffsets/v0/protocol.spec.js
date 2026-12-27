const Decoder = require('../../../decoder')
const Encoder = require('../../../encoder')
const apiKeys = require('../../apiKeys')
const request = require('./request')
const response = require('./response')

const responseBytes = ({ errorCode = 0, partitionErrorCode = 0 } = {}) =>
  new Encoder()
    .writeInt16(errorCode)
    .writeInt32(0)
    .writeArray([
      new Encoder()
        .writeString('topic-a')
        .writeArray([new Encoder().writeInt32(0).writeInt16(partitionErrorCode)]),
    ]).buffer

describe('Protocol > Requests > DeleteConsumerGroupOffsets > v0', () => {
  test('uses the OffsetDelete api key', () => {
    expect(apiKeys.DeleteConsumerGroupOffsets).toEqual(47)
  })

  test('request', async () => {
    const topics = [{ topic: 'topic-a', partitions: [0, 1] }]
    const encoder = await request({ groupId: 'group-a', topics }).encode()
    const decoder = new Decoder(encoder.buffer)

    expect(decoder.readString()).toEqual('group-a')
    expect(
      decoder.readArray(d => ({
        topic: d.readString(),
        partitions: d.readArray(p => p.readInt32()),
      }))
    ).toEqual(topics)
  })

  test('response', async () => {
    const data = await response.decode(responseBytes())

    expect(data).toEqual({
      errorCode: 0,
      throttleTimeMs: 0,
      results: [{ topic: 'topic-a', partitions: [{ partition: 0, errorCode: 0 }] }],
    })
    await expect(response.parse(data)).resolves.toBeTruthy()
  })

  test('throws on a top level error', async () => {
    const data = await response.decode(responseBytes({ errorCode: 16 }))

    await expect(response.parse(data)).rejects.toHaveProperty('type', 'NOT_COORDINATOR_FOR_GROUP')
  })

  test('keeps partition errors in the results', async () => {
    const data = await response.decode(responseBytes({ partitionErrorCode: 86 }))

    expect(data.results[0].partitions[0].error.type).toEqual('GROUP_SUBSCRIBED_TO_TOPIC')
  })
})
