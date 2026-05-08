import './style.css';
import { app } from './ui/app';

document.querySelector<HTMLDivElement>('#app')!.innerHTML = app();
