import { createApp } from "vue";
import App from "./App.vue";
import { notify } from "./api";
import "./style.css";

const app = createApp(App);
app.config.errorHandler = (error) =>
  notify(error instanceof Error ? error.message : "操作失败，请稍后重试", true);
app.mount("#app");
