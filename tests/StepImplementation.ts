import { Step } from 'gauge-ts';
import assert = require('assert');
import axios, { AxiosResponse } from 'axios';
import { Kafka, logLevel } from 'kafkajs';
import * as avro from 'avsc';
import { chromium } from 'playwright';

const api = process.env.ORDER_API_URL || 'http://localhost:18081';
const projection = process.env.ORDER_PROJECTION_URL || 'http://localhost:18082';
const ui = process.env.ORDER_UI_URL || 'http://localhost:18080';
const registry = process.env.SCHEMA_REGISTRY_URL || 'http://localhost:18001';
const brokers = (process.env.KAFKA_BROKERS || 'localhost:19092').split(',');

async function until<T>(action: () => Promise<T>, predicate: (value: T) => boolean, timeoutMs = 12000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let value = await action();
  while (!predicate(value) && Date.now() < deadline) {
    await new Promise(resolve => setTimeout(resolve, 300));
    value = await action();
  }
  if (!predicate(value)) throw new Error('Timed out waiting for expected evidence');
  return value;
}

// One registry lookup per schema id, not one per message.
const schemas = new Map<number, Promise<avro.Type>>();

function schemaFor(schemaId: number): Promise<avro.Type> {
  let schema = schemas.get(schemaId);
  if (!schema) {
    schema = axios.get(`${registry}/schemas/ids/${schemaId}`).then(response => avro.Type.forSchema(JSON.parse(response.data.schema)));
    schema.catch(() => schemas.delete(schemaId));
    schemas.set(schemaId, schema);
  }
  return schema;
}

/** Decodes a Confluent Avro message; anything else on the topic is skipped, not fatal. */
async function decode(value: Buffer | null): Promise<{ schemaId: number; decoded: any } | null> {
  if (!value || value.length < 5 || value[0] !== 0) return null;
  const schemaId = value.readUInt32BE(1);
  return { schemaId, decoded: (await schemaFor(schemaId)).fromBuffer(value.subarray(5)) };
}

/** Events older than the order cannot belong to it; the margin covers clock skew between runner and service. */
const EVENT_CLOCK_MARGIN_MS = 60_000;

export default class StepImplementation {
  private response!: AxiosResponse<any>;
  private order: any;
  private submittedAt = 0;

  @Step('Customer <customer> submits a limit <side> order for <quantity> <instrument> at <price> EUR')
  public async submitOrder(customer: string, side: string, quantity: string, instrument: string, price: string) {
    this.submittedAt = Date.now();
    this.response = await axios.post(`${api}/orders`, { customerId: customer, side, quantity: Number(quantity), instrument, limitPrice: Number(price) });
    this.order = this.response.data;
  }

  @Step('The order command API accepts the order with status <status>')
  public async orderAccepted(status: string) {
    assert.equal(this.response.status, 201);
    assert.equal(this.order.status, status);
  }

  @Step('An Avro order-created event exists for the order on topic <topic>')
  public async orderCreatedEvent(topic: string) {
    const kafka = new Kafka({ clientId: 'order-acceptance', brokers, logLevel: logLevel.NOTHING });
    const groupId = `acceptance-${Date.now()}`;
    /*
      Start at the order, not at the beginning of the topic. Reading from the
      beginning grew with every run: at 31,000 events the step spent its whole
      timeout on old orders and never reached its own.
    */
    const admin = kafka.admin();
    await admin.connect();
    try {
      const partitions = await admin.fetchTopicOffsetsByTimestamp(topic, this.submittedAt - EVENT_CLOCK_MARGIN_MS);
      await admin.setOffsets({ groupId, topic, partitions });
    } finally { await admin.disconnect(); }

    const consumer = kafka.consumer({ groupId });
    await consumer.connect();
    await consumer.subscribe({ topic, fromBeginning: false });
    let timer: NodeJS.Timeout | undefined;
    try {
      await new Promise<void>((resolve, reject) => {
        timer = setTimeout(() => reject(new Error(`No ${this.order.orderId} event on ${topic}`)), 12000);
        consumer.run({ eachMessage: async ({ message }) => {
          const event = await decode(message.value);
          if (event?.decoded.orderId === this.order.orderId) resolve();
        }}).catch(reject);
      });
    } finally {
      clearTimeout(timer);
      await consumer.disconnect();
    }
  }

  @Step('The order is partially executed through Kafka')
  public async partiallyExecuted() {
    await until(async () => (await axios.get(`${projection}/orders/${this.order.orderId}`, { validateStatus: () => true })).data, value => value.status === 'PARTIALLY_FILLED');
  }

  @Step('The order eventually reaches status <status>')
  public async reachesStatus(status: string) {
    this.order = await until(async () => (await axios.get(`${projection}/orders/${this.order.orderId}`, { validateStatus: () => true })).data, value => value.status === status);
  }

  @Step('The risk decision explains <reason>')
  public async riskReason(reason: string) {
    assert.ok(String(this.order.reason || '').toLowerCase().includes(reason.toLowerCase()), `Risk reason does not contain ${reason}`);
  }

  @Step('The order history shows the submitted order with status <status>')
  public async orderHistory(status: string) {
    const browser = await chromium.launch({ headless: true });
    const page = await browser.newPage();
    try {
      await page.goto(ui);
      const row = page.locator(`[data-order-id="${this.order.orderId}"]`);
      await row.waitFor({ state: 'visible', timeout: 12000 });
      assert.equal(await row.getAttribute('data-status'), status, `UI does not show ${status}`);
    } finally { await browser.close(); }
  }
}
